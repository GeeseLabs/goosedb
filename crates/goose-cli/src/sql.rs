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

//! Top-level SQL execution routing across local, remote, detached, and interactive modes.

mod connection;
mod copy_upload;
mod local;
mod workbench;

use std::io;
use std::io::IsTerminal;
use std::io::Read;
use std::io::Write;
use std::path::PathBuf;

use goose_control::split_sql_statement_ranges;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

use self::connection::Connection;
pub(crate) use self::connection::connection_words;
#[cfg(feature = "test-utils")]
pub use self::connection::open_connection_cancellable;
pub(crate) use self::copy_upload::InputBindings;
pub(crate) use self::copy_upload::InputTarget;
use self::copy_upload::input_file;
use self::copy_upload::input_format;
use self::copy_upload::parse_inputs;
use self::copy_upload::release;
use self::copy_upload::stage;
use self::copy_upload::upload_commit_idempotency_key;
pub use self::local::LocalSql;
#[cfg(feature = "test-utils")]
pub use self::workbench::is_explain_analyze;
use self::workbench::run_interactive_repl;
use crate::cli::ConfigFiles;
use crate::cli::InputFormatArg;
use crate::cli::OutputFormat;
use crate::cli::SqlArgs;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::output::QueryOutput;
use crate::platform::prepare_local_warehouse;
use crate::repl;
use crate::stdin_sniff;
use crate::workspace;

enum OutputDestination {
    Stdout,
    TextFile { path: PathBuf },
    BinaryFile { path: PathBuf, format: &'static str },
}

/// Opens the destination file lazily on first write so failing queries never create or truncate it.
struct LazyFileWriter {
    path: PathBuf,
    writer: Option<io::BufWriter<std::fs::File>>,
}

impl LazyFileWriter {
    fn new(path: PathBuf) -> Self {
        Self { path, writer: None }
    }

    fn ensure_open(&mut self) -> io::Result<&mut io::BufWriter<std::fs::File>> {
        if self.writer.is_none() {
            if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::File::create(&self.path)?;
            self.writer = Some(io::BufWriter::with_capacity(64 * 1024, file));
        }
        Ok(self.writer.as_mut().expect("writer initialized"))
    }
}

impl Write for LazyFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.ensure_open()?.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.writer.as_mut() {
            Some(writer) => writer.flush(),
            None => Ok(()),
        }
    }
}

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: SqlArgs,
    files: &ConfigFiles,
) -> exn::Result<(), CliError> {
    if let Some(ref perf_out) = args.perf_out {
        crate::profile::export::validate_profile_export_path(perf_out)
            .map_err(CliError::invalid_arg)?;
    }
    let stdin_inputs = args.inputs.iter().filter(|s| s.ends_with("=-")).count();
    let job_options = client::JobOptions {
        write_origin: args.write_origin.clone(),
        idempotency_key: args.idempotency_key.clone(),
    };
    if job_options
        .idempotency_key
        .as_deref()
        .is_some_and(|key| key.trim().is_empty())
    {
        exn::bail!(CliError::invalid_arg("--idempotency-key cannot be empty"));
    }
    if stdin_inputs > 1
        || (stdin_inputs == 1
            && args.command.is_none()
            && args
                .file
                .as_deref()
                .is_none_or(|p| p == std::path::Path::new("-")))
    {
        exn::bail!(CliError::invalid_arg(
            "Stdin can supply only one input or the SQL script"
        ));
    }
    let sql_from_stdin = args
        .file
        .as_deref()
        .is_some_and(|path| goose_io::is_stdin_location(&path.to_string_lossy()));
    let source_name = args
        .file
        .as_deref()
        .filter(|_| !sql_from_stdin)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| if sql_from_stdin { "stdin" } else { "SQL" }.into());
    let mut script = match args.file {
        Some(ref path) => Some(repl::read_script_input(path, sql_from_stdin)?),
        None => args.command,
    };
    let stdin_is_tty = io::stdin().is_terminal();
    let stdout_is_tty = io::stdout().is_terminal();
    if (!args.params.is_empty()
        || args.options.common.scratch_dir.is_some()
        || !args.inputs.is_empty()
        || args.output.is_some())
        && script.is_none()
        && !stdin_is_tty
    {
        script = Some(repl::read_script_input(std::path::Path::new("-"), true)?);
    }
    if args.output.is_some() && script.as_deref().is_none_or(|s| s.trim().is_empty()) {
        exn::bail!(CliError::invalid_arg(
            "-o/--output requires SQL input (-c, -f, or piped stdin)"
        ));
    }
    if !args.params.is_empty() {
        let sql = script
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| CliError::invalid_arg("--param requires SQL input"))?;
        script = Some(crate::drilldown::bind(sql, &args.params)?);
    }
    let interactive = script.is_none() && stdin_is_tty && stdout_is_tty;
    let settings =
        config::client::ClientSettings::resolve(ctx, &args.options, files, stdout_is_tty, false)?;
    let target = settings.target(ctx)?;
    if job_options.idempotency_key.is_some() {
        if target.is_none() && !args.detach {
            exn::bail!(CliError::invalid_arg(
                "--idempotency-key applies to remote jobs; select a coordinator with --connect (-C) <TARGET>"
            ));
        }
        if !args.detach
            && script
                .as_deref()
                .is_none_or(|sql| split_sql_statement_ranges(sql).len() != 1)
        {
            exn::bail!(CliError::invalid_arg(
                "--idempotency-key requires exactly one SQL statement"
            ));
        }
    }
    if target.is_some() {
        let common = &args.options.common;
        let cache = &args.options.cache;
        for (flag, present) in [
            ("--threads", common.threads.is_some()),
            ("--memory-limit", common.memory_limit.is_some()),
            ("--cache-dir", cache.cache_dir.is_some()),
            ("--cache-disk", cache.cache_disk.is_some()),
            ("--cache-memory", cache.cache_memory.is_some()),
        ] {
            if present {
                exn::bail!(CliError::invalid_arg(format!(
                    "{flag} is local-only and cannot be used with --connect"
                )));
            }
        }
    }
    if let Some(tag) = &args.tag {
        crate::job_ref::tag_name(tag)?;
        if tag == crate::job_ref::LAST {
            exn::bail!(CliError::invalid_arg(
                "The tag 'last' is reserved for the most recent job"
            ));
        }
    }
    let remote_inputs = args.detach || target.is_some();
    let mut parsed_inputs = parse_inputs(ctx, &args.inputs, remote_inputs)?;
    let mut coordinator_id = args.coordinator_id.clone();
    if args.detach {
        let sql = match script {
            Some(sql) => sql,
            None if !stdin_is_tty => repl::read_script_input(std::path::Path::new("-"), true)?,
            None => exn::bail!(CliError::invalid_arg(
                "--detach requires SQL (-c, -f, or piped stdin)"
            )),
        };
        let statements = split_sql_statement_ranges(&sql);
        let [range] = statements.as_slice() else {
            exn::bail!(CliError::invalid_arg(
                "--detach requires exactly one SQL statement"
            ));
        };
        let (remote, submit_sql) = if let Some(target) = target {
            let spec = workspace::load_with_profile(
                ctx,
                settings.workspace.as_deref(),
                args.options.context.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            (
                client::Remote::from_target(ctx, &target)?
                    .with_stage_execution_mode(settings.stage_execution_mode)
                    .with_job_options(job_options.clone())
                    .with_workspace(spec)?,
                sql[range.clone()].to_owned(),
            )
        } else {
            let posture =
                local_workspace_posture(settings.workspace.is_some(), settings.workspace_explicit)?;
            let spec = workspace::load_with_profile(
                ctx,
                settings.workspace.as_deref(),
                args.options.context.profile.as_deref(),
                posture.clone(),
            )
            .await?;
            let db = Database::open(
                ":memory:",
                DatabaseOptions::new()
                    .with_workspace_spec(spec)
                    .with_trust_posture(posture.clone()),
            )
            .map_err(CliError::from_dataframe)?;
            let local = LocalSql::new_with_posture(ctx, &db, posture)?;
            let (remote, submit_sql) =
                local.remote_async(&sql[range.clone()]).await?.ok_or_else(|| {
                    CliError::invalid_arg(
                        "--detach requires a coordinator. Select --connect, or use a remote catalog.",
                    )
                })?;
            (remote.with_job_options(job_options.clone()), submit_sql)
        };
        let mut release_on_err = true;
        let result = async {
            stage(&remote, &mut parsed_inputs, &mut coordinator_id).await?;
            let idempotency_key = upload_commit_idempotency_key(&submit_sql, &parsed_inputs, 0);
            match remote
                .submit_detached_with_idempotency(
                    &submit_sql,
                    &parsed_inputs,
                    coordinator_id.as_deref(),
                    idempotency_key.as_deref(),
                )
                .await
            {
                Ok(submitted) => {
                    release_on_err = false;
                    Ok(submitted)
                }
                Err(err) => {
                    release_on_err = client::Remote::is_definite_pre_creation_rejection(&err);
                    Err(err)
                }
            }
        }
        .await;
        if result.is_err() && release_on_err {
            release(&remote, &parsed_inputs, coordinator_id.as_deref()).await;
        }
        let (reference, state_id) =
            result.map_err(|e| CliError::at_source(e, &sql, range.clone(), &source_name))?;
        let endpoint = settings
            .connection
            .is_none()
            .then(|| crate::job_ref::sanitize_endpoint(remote.endpoint()))
            .flatten();
        let recent = crate::job_ref::RecentJob {
            job_id: reference.id.clone(),
            compute: settings.connection.clone(),
            endpoint,
            tag: args.tag.clone(),
            coordinator_id: reference.coordinator.clone(),
            state_id: state_id.clone(),
            submitted_at_ms: 0,
        };
        if let Err(e) =
            crate::job_ref::record(ctx, &crate::job_ref::recent_jobs_path(ctx), recent.clone())
        {
            crate::output::stderr_line(format_args!(
                "warning: cannot record the job in local history: {e}"
            ))?;
        }
        if args.options.format == Some(OutputFormat::Json) {
            let mut payload = serde_json::json!({
                "job_id": reference.id,
                "coordinator_id": reference.coordinator,
                "ref": recent.reference(),
            });
            if let Some(state_id) = state_id {
                payload["state_id"] = state_id.into();
            }
            return crate::output::stdout_line(format_args!("{payload}"));
        }
        return crate::output::stdout_line(format_args!("{}", recent.reference()));
    }

    let mut mode =
        repl::ReplSettings::new(ctx, settings.format, args.explain, args.perf, interactive);
    mode.render.ascii = settings.ascii;
    mode.render.headers = settings.headers;
    mode.render.explicit_format = settings.explicit_format;
    mode.render.json_errors = settings.json_errors;
    mode.render.null_value = settings.null_value.clone();
    mode.render.profile_export = args.perf_out.clone();
    if let Some(max_rows) = settings.max_rows {
        mode.render.max_rows = max_rows;
    }
    if let Some(dir) = &args.options.common.scratch_dir {
        mode.render.drafts = Some(
            crate::drilldown::prepare(ctx, dir)
                .map_err(|e| CliError::invalid_arg(e.to_string()))?,
        );
    }
    mode.timer = settings.timing;
    mode.ai_cmd = settings.ai_cmd.clone();
    mode.editor = settings.editor.clone();
    mode.render.color = mode.editor.color;
    mode.render.expanded = settings.expanded;
    mode.render.show_types = settings.show_types;
    mode.render.max_col_width = settings.max_col_width;
    mode.render.float_digits = settings.float_digits;

    let output_dest = match args.output {
        None => OutputDestination::Stdout,
        Some(dest) => {
            let bin_fmt = crate::dataset::output_format_name(&dest.to_string_lossy());
            if args.options.format.is_none()
                && let Some(fmt @ ("goose" | "parquet")) = bin_fmt
            {
                OutputDestination::BinaryFile {
                    path: dest,
                    format: fmt,
                }
            } else {
                let fmt = args
                    .options
                    .format
                    .or_else(|| crate::output::format_from_output_path(&dest))
                    .unwrap_or(settings.format);
                mode.render.format = fmt;
                mode.render.terminal = false;
                mode.render.explicit_format = true;
                mode.render.headers = !args.options.no_header;
                OutputDestination::TextFile { path: dest }
            }
        }
    };

    let mut piped_sql_prefix: Option<Vec<u8>> = None;
    if script.is_none() && !stdin_is_tty {
        match read_first_stdin_byte()? {
            Some(byte) => piped_sql_prefix = Some(vec![byte]),
            None => {
                let bare_invocation = target.is_none()
                    && args.options.context.catalog.is_none()
                    && args.options.context.workspace.is_none()
                    && args.options.remote.connect.is_none()
                    && args.options.format.is_none()
                    && args.input_format.is_none()
                    && args.inputs.is_empty();
                if bare_invocation {
                    use clap::CommandFactory as _;
                    let usage = crate::cli::Cli::command().render_usage();
                    crate::output::stderr_line(format_args!(
                        "{usage}\nRun 'goose --help' for commands, or run 'goose' in an interactive terminal for the SQL REPL."
                    ))?;
                }
                return Ok(());
            }
        }
    }

    if let Some(target) = target {
        if crate::profile::capture_path(ctx).is_some()
            && script
                .as_deref()
                .is_none_or(|s| split_sql_statement_ranges(s).len() != 1)
        {
            exn::bail!(CliError::invalid_arg(
                "profiling requires one SQL statement"
            ));
        }
        if settings.connection_label == "endpoint (environment)" && !interactive {
            crate::output::stderr_line(format_args!(
                "Using the remote coordinator selected by GOOSE_CONNECT. Unset GOOSE_CONNECT to run locally."
            ))?;
        }
        if !parsed_inputs.is_empty() || coordinator_id.is_some() {
            let sql = script.as_deref().unwrap_or_default();
            let statements = split_sql_statement_ranges(sql);
            if statements.is_empty() {
                exn::bail!(CliError::invalid_arg(
                    "--input and --coordinator-id require SQL input"
                ));
            }
            let spec = workspace::load_with_profile(
                ctx,
                settings.workspace.as_deref(),
                args.options.context.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            let remote = client::Remote::from_target(ctx, &target)?
                .with_stage_execution_mode(settings.stage_execution_mode)
                .with_job_options(job_options.clone())
                .with_workspace(spec)?;
            let mut interrupt = repl::Interrupt::new()?;
            let mut safe_to_release = true;
            let result = async {
                tokio::select! {
                    biased;
                    received = interrupt.recv() => {
                        received?;
                        exn::bail!(CliError::interrupted());
                    }
                    result = stage(&remote, &mut parsed_inputs, &mut coordinator_id) => result?,
                }
                // Once uploads are staged and job execution begins, only delete staged uploads
                // after every submitted job reaches a confirmed terminal state (or definite 4xx
                // pre-creation rejection). Unknown transport/timeout errors leave the staged
                // upload intact until TTL expiry so in-flight or retried jobs can read it.
                safe_to_release = false;
                match output_dest {
                    OutputDestination::BinaryFile { path, format } => {
                        let mut last_output: Option<QueryOutput> = None;
                        for (stmt_index, range) in statements.into_iter().enumerate() {
                            let stmt_sql = &sql[range.clone()];
                            let idempotency_key =
                                upload_commit_idempotency_key(stmt_sql, &parsed_inputs, stmt_index);
                            let mut confirmed_terminal = false;
                            let output = match remote
                                .query_output_with_inputs_tracked(
                                    stmt_sql,
                                    &parsed_inputs,
                                    coordinator_id.as_deref(),
                                    idempotency_key.as_deref(),
                                    mode.editor.color,
                                    Some(&mut interrupt),
                                    &mut confirmed_terminal,
                                )
                                .await
                            {
                                Ok(output) => output,
                                Err(e) => {
                                    safe_to_release = confirmed_terminal;
                                    return Err(CliError::at_source(
                                        e,
                                        sql,
                                        range.clone(),
                                        &source_name,
                                    ));
                                }
                            };
                            mode.report_time(Some(output.wall_ms))?;
                            last_output = Some(output);
                        }
                        if let Some(output) = last_output {
                            crate::output::write_binary_output(
                                &remote.ctx,
                                &output,
                                &path,
                                format,
                            )?;
                        }
                    }
                    OutputDestination::Stdout | OutputDestination::TextFile { .. } => {
                        let mut out: Box<dyn Write> = match output_dest {
                            OutputDestination::TextFile { path } => {
                                Box::new(LazyFileWriter::new(path))
                            }
                            OutputDestination::Stdout => Box::new(io::BufWriter::new(io::stdout())),
                            OutputDestination::BinaryFile { .. } => unreachable!(),
                        };
                        for (stmt_index, range) in statements.into_iter().enumerate() {
                            let stmt_sql = &sql[range.clone()];
                            let idempotency_key =
                                upload_commit_idempotency_key(stmt_sql, &parsed_inputs, stmt_index);
                            let mut confirmed_terminal = false;
                            let elapsed = match remote
                                .query_timed_with_inputs_tracked(
                                    stmt_sql,
                                    &parsed_inputs,
                                    coordinator_id.as_deref(),
                                    idempotency_key.as_deref(),
                                    &mode,
                                    &mut *out,
                                    Some(&mut interrupt),
                                    &mut confirmed_terminal,
                                )
                                .await
                            {
                                Ok(elapsed) => elapsed,
                                Err(e) => {
                                    safe_to_release = confirmed_terminal;
                                    return Err(CliError::at_source(
                                        e,
                                        sql,
                                        range.clone(),
                                        &source_name,
                                    ));
                                }
                            };
                            out.flush().map_err(CliError::from_output)?;
                            mode.report_time(elapsed)?;
                        }
                    }
                }
                safe_to_release = true;
                Ok(())
            }
            .await;
            if safe_to_release {
                release(&remote, &parsed_inputs, coordinator_id.as_deref()).await;
            }
            return result;
        }
        if let Some(sql) = script.as_deref()
            && matches!(output_dest, OutputDestination::Stdout)
            && is_explain_placement_only(sql)
        {
            let placement = serde_json::json!({
                "endpoint": target.endpoint,
                "workspace": {},
            });
            return crate::output::stdout_line(format_args!("{placement}"));
        }
        let spec = workspace::load_with_profile(
            ctx,
            settings.workspace.as_deref(),
            args.options.context.profile.as_deref(),
            WorkspacePosture::RemoteUntrusted,
        )
        .await?;
        let remote = client::Remote::from_target(ctx, &target)?
            .with_stage_execution_mode(settings.stage_execution_mode)
            .with_job_options(job_options)
            .with_workspace(spec)?;
        return run_remote_sql(
            remote,
            script.as_deref(),
            piped_sql_prefix,
            &source_name,
            settings.connection_label,
            mode,
            output_dest,
        )
        .await;
    }
    if coordinator_id.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--coordinator-id requires a coordinator (--connect)"
        ));
    }

    let posture =
        local_workspace_posture(settings.workspace.is_some(), settings.workspace_explicit)?;
    let mut spec = workspace::load_with_profile(
        ctx,
        settings.workspace.as_deref(),
        args.options.context.profile.as_deref(),
        posture.clone(),
    )
    .await?;
    let job_cache = crate::job_ref::ResultCache::new(ctx, &settings.cache);
    let mut staged = Vec::new();
    for input in parsed_inputs.local_sources_mut() {
        if input == "-" {
            let ext = input_format(input)?;
            let mut file = tempfile::Builder::new()
                .prefix(".goose-input-")
                .suffix(&format!(".{ext}"))
                .tempfile()
                .map_err(repl::output_error)?;
            std::io::copy(&mut input_file(input)?, &mut file).map_err(repl::output_error)?;
            *input = file.path().to_string_lossy().into_owned();
            staged.push(file);
        }
        if crate::job_ref::JobSpec::is_reference_syntax(input)
            && !std::path::Path::new(input).is_file()
        {
            let path = crate::job::local_result_file(ctx, input, files, &job_cache).await?;
            *input = path.to_string_lossy().into_owned();
        }
    }
    crate::drilldown::add_inputs(ctx, &mut spec, parsed_inputs, mode.render.drafts.as_deref())?;
    crate::job::bind_job_tables(ctx, &mut spec, files, &job_cache).await?;
    if let Some(sql) = script.take() {
        script = Some(crate::job::bind_job_functions(ctx, sql, files, &job_cache).await?);
    }

    let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
    let mut empty_stdin_bytes: Option<usize> = None;
    let warehouse = settings.catalog;

    if let Some(ref sql_text) = script {
        if args.input_format == Some(InputFormatArg::Sql) {
            exn::bail!(CliError::invalid_arg(
                "--input-format sql cannot be combined with a SQL query argument"
            ));
        }
        if !stdin_is_tty
            && !sql_from_stdin
            && stdin_inputs == 0
            && stdin_sniff::sql_references_stdin_alias(sql_text)
            && (!stdin_sniff::workspace_has_relation(&spec, "_")
                || !stdin_sniff::workspace_has_relation(&spec, "stdin"))
        {
            match stdin_sniff::stage_stdin_data_with_status(
                args.input_format,
                settings.memory_limit,
            )? {
                stdin_sniff::StdinStageOutcome::Staged(staged) => {
                    if posture != WorkspacePosture::TrustedHost {
                        exn::bail!(CliError::new(
                            goose_ir::ErrorCode::AccessDenied,
                            "Untrusted workspaces cannot use stdin",
                        ));
                    }
                    stdin_sniff::bind_stdin_views(&mut spec, &staged.source_sql);
                    _staged_stdin = Some(staged);
                }
                stdin_sniff::StdinStageOutcome::Empty { byte_len } => {
                    empty_stdin_bytes = Some(byte_len);
                }
            }
        }
    }

    run_local_sql(LocalSqlConfig {
        ctx: std::sync::Arc::clone(ctx),
        posture,
        warehouse,
        spec,
        script,
        sql_from_stdin,
        empty_stdin_bytes,
        piped_sql_prefix,
        source_name,
        scratch: settings.scratch,
        threads: settings.threads,
        memory_limit: settings.memory_limit,
        cache: settings.cache,
        timeout: settings.timeout,
        max_scan_bytes: settings.max_scan_bytes,
        write_origin: args.write_origin,
        mode,
        output_dest,
    })
    .await
}

fn strip_leading_sql_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(rest) = sql.strip_prefix("--") {
            sql = rest.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(rest) = sql.strip_prefix("/*") {
            let Some((_, tail)) = rest.split_once("*/") else {
                return "";
            };
            sql = tail;
        } else {
            return sql;
        }
    }
}

fn is_explain_placement_only(script: &str) -> bool {
    let statements = split_sql_statement_ranges(script);
    let [range] = statements.as_slice() else {
        return false;
    };
    let mut rest = strip_leading_sql_comments(&script[range.clone()]);
    for keyword in ["explain", "placement"] {
        let Some((word, tail)) = rest.split_at_checked(keyword.len()) else {
            return false;
        };
        if !word.eq_ignore_ascii_case(keyword)
            || tail.starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return false;
        }
        rest = strip_leading_sql_comments(tail);
    }
    !rest.trim().is_empty()
}

pub(crate) fn spawn_blocking_in_context<F, T>(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    f: F,
) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = std::sync::Arc::clone(ctx);
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        f()
    })
}

async fn run_remote_sql(
    mut remote: client::Remote,
    script: Option<&str>,
    piped_sql_prefix: Option<Vec<u8>>,
    source_name: &str,
    connection_label: String,
    mode: repl::ReplSettings,
    output_dest: OutputDestination,
) -> exn::Result<(), CliError> {
    if let Some(script) = script {
        match output_dest {
            OutputDestination::Stdout => {
                for range in split_sql_statement_ranges(script) {
                    remote
                        .query(&script[range.clone()], &mode)
                        .await
                        .map_err(|e| CliError::at_source(e, script, range, source_name))?;
                }
                return Ok(());
            }
            OutputDestination::TextFile { path } => {
                let mut interrupt = repl::Interrupt::new()?;
                let mut out = LazyFileWriter::new(path);
                for range in split_sql_statement_ranges(script) {
                    let elapsed = remote
                        .query_timed(
                            &script[range.clone()],
                            &mode,
                            &mut out,
                            Some(&mut interrupt),
                        )
                        .await
                        .map_err(|e| CliError::at_source(e, script, range, source_name))?;
                    out.flush().map_err(repl::output_error)?;
                    mode.report_time(elapsed)?;
                }
                return Ok(());
            }
            OutputDestination::BinaryFile { path, format } => {
                let mut interrupt = repl::Interrupt::new()?;
                let mut last_output: Option<QueryOutput> = None;
                for range in split_sql_statement_ranges(script) {
                    let output = remote
                        .query_output_timed(
                            &script[range.clone()],
                            mode.editor.color,
                            Some(&mut interrupt),
                        )
                        .await
                        .map_err(|e| CliError::at_source(e, script, range, source_name))?;
                    if let Some(output) = output {
                        mode.report_time(Some(output.wall_ms))?;
                        last_output = Some(output);
                    }
                }
                let output = last_output.ok_or_else(|| {
                    CliError::invalid_arg("-o/--output requires a SQL query that produces a result")
                })?;
                return crate::output::write_binary_output(&remote.ctx, &output, &path, format);
            }
        }
    }
    let ctx = std::sync::Arc::clone(&remote.ctx);
    spawn_blocking_in_context(&ctx, move || {
        if let Some(prefix) = piped_sql_prefix {
            let connection = std::cell::RefCell::new(Connection::remote(remote));
            let mut interrupt = repl::Interrupt::new()?;
            let reader = io::BufReader::new(io::Cursor::new(prefix).chain(io::stdin().lock()));
            return repl::run_with_ai_context(
                reader,
                io::stdout(),
                mode,
                || {
                    let conn = connection.borrow();
                    (
                        crate::tui::ai::active_catalog_from_label(&conn.label()),
                        conn.catalog(),
                    )
                },
                |text, mode, out| {
                    connection
                        .borrow_mut()
                        .execute(text, mode, out, &mut interrupt)
                },
            );
        }
        run_interactive_repl(Connection::remote(remote), &connection_label, mode)
    })
    .await
    .map_err(|e| CliError::internal(format!("Remote REPL failed: {e}")))?
}

struct LocalSqlConfig {
    ctx: std::sync::Arc<goose_ir::GlobalContext>,
    posture: WorkspacePosture,
    warehouse: Option<String>,
    spec: WorkspaceSpec,
    script: Option<String>,
    sql_from_stdin: bool,
    empty_stdin_bytes: Option<usize>,
    piped_sql_prefix: Option<Vec<u8>>,
    source_name: String,
    scratch: Option<PathBuf>,
    threads: usize,
    memory_limit: Option<usize>,
    cache: goose_io::CacheSettings,
    timeout: Option<std::time::Duration>,
    max_scan_bytes: Option<u64>,
    write_origin: Option<crate::cli::WriteOriginArg>,
    mode: repl::ReplSettings,
    output_dest: OutputDestination,
}

async fn run_local_sql(cfg: LocalSqlConfig) -> exn::Result<(), CliError> {
    let memory_limit_bytes = cfg.memory_limit;
    let scratch_dir = cfg.scratch;
    let num_threads = cfg.threads;
    prepare_local_warehouse(cfg.warehouse.as_deref(), true)?;
    let mut cache = cfg.cache;
    if cache
        .cache_dir
        .as_ref()
        .is_some_and(|dir| dir.as_os_str().is_empty())
    {
        exn::bail!(CliError::invalid_arg("cache_dir must be a directory"));
    }
    cache.cache_dir = cache.cache_dir.map(|path| path.join("sql"));
    let ctx = std::sync::Arc::clone(&cfg.ctx);
    spawn_blocking_in_context(&ctx, move || {
        let global = cfg.ctx;
        let mut db_opts = DatabaseOptions::new()
            .with_workspace_spec(cfg.spec)
            .with_trust_posture(cfg.posture.clone())
            .with_cache_settings(cache)
            .with_num_threads(num_threads);
        db_opts.scratch_dir = scratch_dir;
        db_opts.memory_limit_bytes = memory_limit_bytes;
        let db = Database::open(cfg.warehouse.as_deref().unwrap_or(":memory:"), db_opts)
            .map_err(CliError::from_dataframe)?;
        let local = LocalSql::new_with_posture_timeout_and_origin(
            &global,
            &db,
            cfg.posture,
            cfg.timeout,
            cfg.write_origin,
        )?;
        let _scan_budget = goose_vector::ScanByteBudget::new(cfg.max_scan_bytes).enter();
        local
            .session
            .set_stdin_available(cfg.script.is_some() && !cfg.sql_from_stdin);
        if let Some(script) = cfg.script {
            let stdout = io::stdout();
            let stdout_is_terminal = stdout.is_terminal();
            let binary_dest = match &cfg.output_dest {
                OutputDestination::BinaryFile { path, format } => Some((path.clone(), *format)),
                _ => None,
            };
            let mut options = crate::output::RenderOptions {
                terminal: matches!(cfg.output_dest, OutputDestination::Stdout)
                    && stdout_is_terminal,
                ..cfg.mode.render.clone()
            };
            let mut out: Box<dyn Write> = match cfg.output_dest {
                OutputDestination::Stdout => {
                    Box::new(io::BufWriter::with_capacity(64 * 1024, stdout.lock()))
                }
                OutputDestination::TextFile { path } => Box::new(LazyFileWriter::new(path)),
                OutputDestination::BinaryFile { .. } => Box::new(io::sink()),
            };
            let mut interrupt = repl::Interrupt::new()?;
            let statements = split_sql_statement_ranges(&script);
            let env_capture = crate::profile::capture_path(&global);
            if env_capture.is_some() && statements.len() != 1 {
                exn::bail!(CliError::invalid_arg(
                    "profiling requires one SQL statement"
                ));
            }
            let inline_perf_out = if env_capture.is_none() && statements.len() == 1 {
                options.profile_export.take()
            } else {
                None
            };
            let mut last_binary_output: Option<QueryOutput> = None;
            for range in statements {
                let sql = &script[range.clone()];
                if local.edit_workspace(sql, &mut *out)? {
                    continue;
                }
                if let Some((mut remote, remote_sql)) = local
                    .remote(sql)
                    .map_err(|e| CliError::at_source(e, &script, range.clone(), &cfg.source_name))?
                {
                    if binary_dest.is_some() {
                        let output = tokio::runtime::Handle::current()
                            .block_on(remote.query_output_timed(
                                &remote_sql,
                                cfg.mode.editor.color,
                                Some(&mut interrupt),
                            ))
                            .map_err(|e| {
                                let enriched =
                                    CliError::enrich_empty_stdin(e, cfg.empty_stdin_bytes);
                                CliError::at_source(enriched, &script, range, &cfg.source_name)
                            })?;
                        local.invalidate_catalog();
                        if let Some(output) = output {
                            cfg.mode.report_time(Some(output.wall_ms))?;
                            last_binary_output = Some(output);
                        }
                        continue;
                    }
                    let mut remote_mode = cfg.mode.clone();
                    if let Some(ref dest) = inline_perf_out {
                        remote_mode.render.profile_export = Some(dest.clone());
                    }
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(
                            &remote_sql,
                            &remote_mode,
                            &mut *out,
                            Some(&mut interrupt),
                        ))
                        .map_err(|e| {
                            let enriched = CliError::enrich_empty_stdin(e, cfg.empty_stdin_bytes);
                            CliError::at_source(enriched, &script, range, &cfg.source_name)
                        })?;
                    local.invalidate_catalog();
                    out.flush().map_err(repl::output_error)?;
                    cfg.mode.report_time(elapsed)?;
                    continue;
                }
                let inline_capture_dir = if inline_perf_out.is_some() {
                    Some(
                        tempfile::Builder::new()
                            .prefix("goose-perf-")
                            .tempdir()
                            .map_err(repl::output_error)?,
                    )
                } else {
                    None
                };
                let active_capture = env_capture
                    .as_deref()
                    .or_else(|| inline_capture_dir.as_ref().map(|d| d.path()));
                let started_capture = if active_capture.is_some() {
                    crate::profile::start(&global).is_ok()
                } else {
                    false
                };
                let result = local.execute_interruptible(sql, &cfg.mode, &mut interrupt);
                if let Some(path) = active_capture.filter(|_| started_capture) {
                    crate::profile::finish(
                        path,
                        result
                            .as_ref()
                            .ok()
                            .and_then(|output| output.profile.as_ref())
                            .and_then(|root| root.shuffle.as_ref()),
                    )
                    .map_err(|error| CliError::internal(error.to_string()))?;
                }
                let result = result.map_err(|e| {
                    let enriched = CliError::enrich_empty_stdin(e, cfg.empty_stdin_bytes);
                    CliError::at_source(enriched, &script, range, &cfg.source_name)
                })?;
                if let Some(path) = env_capture
                    .as_ref()
                    .filter(|_| global.env_var("GOOSE_PROFILE_SAVE_SQL").as_deref() == Some("1"))
                {
                    std::fs::write(path.join("query.sql"), sql).map_err(repl::output_error)?;
                }
                if let Some(dest) = inline_perf_out.as_deref() {
                    if let Some(cap_dir) = inline_capture_dir.as_ref().filter(|_| started_capture) {
                        std::fs::write(cap_dir.path().join("query.sql"), sql)
                            .map_err(repl::output_error)?;
                        let capture_meta = serde_json::json!({
                            "capture_id": crate::profile::capture_id(),
                            "profile": &result.profile,
                        });
                        serde_json::to_writer(
                            std::fs::File::create(cap_dir.path().join("result.json"))
                                .map_err(repl::output_error)?,
                            &capture_meta,
                        )
                        .map_err(|e| CliError::internal(e.to_string()))?;
                        crate::profile::export::from_capture(cap_dir.path(), dest, options.no_sql)
                            .map_err(repl::output_error)?;
                    } else {
                        crate::profile::export::operator_report(dest, &result, sql, options.no_sql)
                            .map_err(repl::output_error)?;
                    }
                    crate::output::stderr_line(format_args!(
                        "Exported profile report: {}",
                        dest.display()
                    ))?;
                }
                let wall_ms = result.wall_ms;
                if binary_dest.is_some() {
                    last_binary_output = Some(result);
                } else {
                    options
                        .render_and_export(
                            &result,
                            sql,
                            cfg.mode.profile,
                            Some((&mut *out, cfg.mode.explain)),
                        )
                        .map_err(repl::output_error)?;
                    out.flush().map_err(repl::output_error)?;
                }
                cfg.mode.report_time(Some(wall_ms))?;
            }
            if let Some((path, format)) = binary_dest {
                let output = last_binary_output.ok_or_else(|| {
                    CliError::invalid_arg("-o/--output requires a SQL query that produces a result")
                })?;
                crate::output::write_binary_output(&global, &output, &path, format)?;
            }
            Ok(())
        } else if let Some(prefix) = cfg.piped_sql_prefix {
            let connection =
                std::cell::RefCell::new(Connection::local(local, cfg.warehouse.as_deref()));
            let mut interrupt = repl::Interrupt::new()?;
            let reader = io::BufReader::new(io::Cursor::new(prefix).chain(io::stdin().lock()));
            repl::run_with_ai_context(
                reader,
                io::stdout(),
                cfg.mode,
                || {
                    let conn = connection.borrow();
                    (
                        crate::tui::ai::active_catalog_from_label(&conn.label()),
                        conn.catalog(),
                    )
                },
                |text, mode, out| {
                    connection
                        .borrow_mut()
                        .execute(text, mode, out, &mut interrupt)
                },
            )
        } else {
            run_interactive_repl(
                Connection::local(local, cfg.warehouse.as_deref()),
                "local",
                cfg.mode,
            )
        }
    })
    .await
    .map_err(|e| CliError::internal(format!("Query task failed: {e}")))?
}

pub(crate) fn local_workspace_posture(
    has_workspace: bool,
    explicit: bool,
) -> exn::Result<WorkspacePosture, CliError> {
    if !has_workspace || explicit {
        return Ok(WorkspacePosture::TrustedHost);
    }
    let root = std::env::current_dir()
        .map_err(|e| CliError::transport(format!("Could not read working directory: {e}")))?;
    Ok(WorkspacePosture::UntrustedProject { root })
}

/// Blocks until non-TTY `stdin` yields its first byte or reaches EOF.
fn read_first_stdin_byte() -> exn::Result<Option<u8>, CliError> {
    let stdin = io::stdin();
    let mut handle = stdin.lock();
    let mut buf = [0u8; 1];
    loop {
        match handle.read(&mut buf) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(buf[0])),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            // On Windows, reading an anonymous pipe whose write end closed without writing
            // surfaces `ERROR_BROKEN_PIPE` instead of `Ok(0)`.
            Err(err) if err.kind() == io::ErrorKind::BrokenPipe => return Ok(None),
            Err(err) => {
                return Err(CliError::transport(format!("Could not read stdin: {err}")).into());
            }
        }
    }
}
