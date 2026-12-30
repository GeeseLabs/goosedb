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

//! Top-level `goose sql` execution routing across local, remote, detached, and interactive modes.

mod connection;
mod copy_upload;
mod local;
mod workbench;

use std::io;
use std::io::IsTerminal;
use std::io::Read;
use std::io::Write;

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
use self::copy_upload::describe_remote_column_types;
use self::copy_upload::input_file;
pub(crate) use self::copy_upload::input_format as copy_upload_input_format;
use self::copy_upload::input_format;
use self::copy_upload::parse_inputs;
pub(crate) use self::copy_upload::release as release_remote_uploads;
use self::copy_upload::release;
pub(crate) use self::copy_upload::stage as stage_remote_uploads;
use self::copy_upload::stage;
use self::copy_upload::stage_typed_csv_as_parquet;
use self::copy_upload::upload_commit_idempotency_key;
pub use self::local::LocalSql;
#[cfg(feature = "test-utils")]
pub use self::workbench::is_explain_analyze;
use self::workbench::run_interactive_repl;
use self::workbench::run_interactive_repl_with_startup;
use crate::cli::CopyFormat;
use crate::cli::ExploreTarget;
use crate::cli::InputFormatArg;
use crate::cli::SqlArgs;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::internal_sql::RelationSource;
use crate::platform::prepare_local_warehouse;
use crate::repl;
use crate::stdin_sniff;
use crate::workspace;

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: SqlArgs,
) -> exn::Result<(), CliError> {
    run_sql_with_upload_in(ctx, args, None, None).await
}

// Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
pub(crate) async fn run_sql_with_upload(
    args: SqlArgs,
    format: Option<CopyFormat>,
    copy_append_target: Option<&str>,
) -> exn::Result<(), CliError> {
    run_sql_with_upload_in(
        goose_ir::GlobalContext::global(),
        args,
        format,
        copy_append_target,
    )
    .await
}

pub(crate) async fn run_sql_with_upload_in(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: SqlArgs,
    format: Option<CopyFormat>,
    copy_append_target: Option<&str>,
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
            && args.sql.is_none()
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
        None => args.command.or(args.sql),
    };
    if (!args.params.is_empty()
        || args.options.common.scratch_dir.is_some()
        || !args.inputs.is_empty())
        && script.is_none()
        && !io::stdin().is_terminal()
    {
        script = Some(repl::read_script_input(std::path::Path::new("-"), true)?);
    }
    if !args.params.is_empty() {
        let sql = script
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| CliError::invalid_arg("--param requires SQL input"))?;
        script = Some(crate::drilldown::bind(sql, &args.params)?);
    }
    let stdin_is_tty = io::stdin().is_terminal();
    let stdout_is_tty = io::stdout().is_terminal();
    let interactive = script.is_none() && stdin_is_tty && stdout_is_tty;
    let settings = config::client::ClientSettings::resolve(ctx, &args.options, interactive, false)?;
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
    let mut parsed_inputs = parse_inputs(
        ctx,
        &args.inputs,
        remote_inputs,
        copy_append_target.is_some(),
    )?;
    let mut coordinator_id = args.coordinator_id.clone();
    if args.detach {
        let sql = match script {
            Some(sql) => sql,
            None if !io::stdin().is_terminal() => {
                repl::read_script_input(std::path::Path::new("-"), true)?
            }
            None => exn::bail!(CliError::invalid_arg(
                "--detach requires SQL, a file or piped input"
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
                args.options.profile.as_deref(),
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
                args.options.profile.as_deref(),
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
            stage(&remote, &mut parsed_inputs, &mut coordinator_id, format).await?;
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
        if args.options.format == Some(crate::cli::OutputFormat::Json) {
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
    let mut mode = repl::ReplSettings::new(settings.format, args.explain, args.perf, interactive);
    mode.render.ascii = settings.ascii;
    mode.render.headers = !settings.no_header;
    mode.render.agent_mode = settings.agent_mode;
    mode.render.agent_table = settings.agent_table;
    mode.render.json_errors = settings.json_errors;
    mode.render.null_value = settings.null_value.clone();
    mode.render.profile_export = args.perf_out.clone();
    if let Some(max_rows) = settings.max_rows {
        mode.render.max_rows = max_rows;
    } else if settings.agent_table || settings.agent_mode {
        mode.render.max_rows = crate::output::DEFAULT_AGENT_MAX_ROWS;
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
    let mut dir_piped_sql_prefix: Option<Vec<u8>> = None;
    if let Some(ExploreTarget::Dir(ref dir)) = args.explore_target
        && script.is_none()
        && target.is_none()
    {
        let explicit_format = args.options.format;
        let stdin_empty = if stdin_is_tty {
            true
        } else if stdout_is_tty && explicit_format.is_none() {
            // Keep interactive TTY preview responsive when a parent process leaves an idle
            // `stdin=PIPE` open without writing.
            !stdin_has_queued_input()
        } else {
            // Non-TTY stdout or explicit `--format` expects deterministic piped SQL or EOF:
            // block for the first byte instead of timing out slow upstream pipelines.
            match read_first_stdin_byte()? {
                Some(byte) => {
                    dir_piped_sql_prefix = Some(vec![byte]);
                    false
                }
                None => true,
            }
        };
        if stdin_empty && (!stdout_is_tty || !stdin_is_tty) {
            let scan = crate::local_scan::scan_local_data_files(dir);
            if !scan.files.is_empty() || stdin_is_tty {
                return crate::cli::render_dir_inventory(&scan, &mode);
            }
            exn::bail!(CliError::invalid_arg(
                "A catalog directory needs SQL input. Use goose sql <directory> -c 'SELECT …' or pipe SQL into goose sql <directory>."
            ));
        }
    }

    if let Some(target) = target {
        if crate::profile::capture_path().is_some()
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
                args.options.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            let mut remote = client::Remote::from_target(ctx, &target)?
                .with_stage_execution_mode(settings.stage_execution_mode)
                .with_job_options(job_options.clone())
                .with_workspace(spec)?;
            let mut interrupt = repl::Interrupt::new()?;
            let mut upload_format = format;
            let mut _typed_stage: Vec<tempfile::NamedTempFile> = Vec::new();
            let mut safe_to_release = true;
            let result = async {
                if let Some(quoted_target) = copy_append_target
                    && let Some(fmt @ (CopyFormat::Csv | CopyFormat::Tsv)) = format
                    && let Some(source_path) =
                        parsed_inputs.get_local("__goose_upload").map(str::to_owned)
                {
                    let column_types =
                        describe_remote_column_types(&mut remote, quoted_target).await?;
                    let source_is_dir = std::path::Path::new(&source_path).is_dir();
                    if !column_types.is_empty() || source_is_dir {
                        let (parquet_tmp, stdin_tmp) = spawn_blocking_in_context(ctx, move || {
                            stage_typed_csv_as_parquet(&source_path, fmt, column_types)
                        })
                        .await
                        .map_err(|e| CliError::internal(format!("Upload staging failed: {e}")))??;
                        let parquet_path = parquet_tmp.path().to_string_lossy().into_owned();
                        _typed_stage.push(parquet_tmp);
                        if let Some(tmp) = stdin_tmp {
                            _typed_stage.push(tmp);
                        }
                        parsed_inputs.insert_local("__goose_upload", parquet_path);
                        upload_format = Some(CopyFormat::Parquet);
                    }
                }
                tokio::select! {
                    biased;
                    received = interrupt.recv() => {
                        received?;
                        exn::bail!(CliError::interrupted());
                    }
                    result = stage(&remote, &mut parsed_inputs, &mut coordinator_id, upload_format) => result?,
                }
                // Once uploads are staged and job execution begins, only delete staged uploads
                // after every submitted job reaches a confirmed terminal state (or definite 4xx
                // pre-creation rejection). Unknown transport/timeout errors leave the staged
                // upload intact until TTL expiry so in-flight or retried jobs can read it.
                safe_to_release = false;
                let mut out = io::BufWriter::new(io::stdout());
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
                            &mut out,
                            Some(&mut interrupt),
                            &mut confirmed_terminal,
                        )
                        .await
                    {
                        Ok(elapsed) => elapsed,
                        Err(e) => {
                            safe_to_release = confirmed_terminal;
                            return Err(CliError::at_source(e, sql, range.clone(), &source_name));
                        }
                    };
                    out.flush().map_err(CliError::from_output)?;
                    mode.report_time(elapsed)?;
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
            args.options.profile.as_deref(),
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
            &source_name,
            settings.connection_label,
            mode,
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
        args.options.profile.as_deref(),
        posture.clone(),
    )
    .await?;
    let job_cache = crate::job_ref::ResultCache::new(ctx, &settings.cache);
    let files = &args.options.remote.files;
    let mut staged = Vec::new();
    for input in parsed_inputs.local_sources_mut() {
        if input == "-"
            || format.is_some_and(|f| crate::dataset::format_name(input) != Some(f.as_str()))
        {
            let ext = input_format(input, format)?;
            let mut file = tempfile::Builder::new()
                .prefix(".goose-input-")
                .suffix(&format!(".{}", ext.as_str()))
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
    if let Some(quoted_target) = copy_append_target
        && let Some(fmt @ (CopyFormat::Csv | CopyFormat::Tsv)) = format
        && let Some(input) = parsed_inputs.remove_local("__goose_upload")
    {
        let path = ctx
            .absolute_path(std::path::Path::new(&input))
            .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
        let source = RelationSource::file(&path.to_string_lossy(), Some(fmt.reader_fn()));
        let upload = RelationSource::table("__goose_upload")?.all().to_sql();
        let select = source.all().to_sql();
        script = Some(match script.take() {
            Some(existing) if existing.contains(&upload) => existing.replacen(&upload, &select, 1),
            _ => format!("INSERT INTO {quoted_target} BY NAME {select}"),
        });
    }
    crate::drilldown::add_inputs(ctx, &mut spec, parsed_inputs, mode.render.drafts.as_deref())?;
    crate::job::bind_job_tables(ctx, &mut spec, files, &job_cache).await?;
    if let Some(sql) = script.take() {
        script = Some(crate::job::bind_job_functions(ctx, sql, files, &job_cache).await?);
    }

    let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
    let mut empty_stdin_bytes: Option<usize> = None;
    let mut piped_sql_prefix: Option<Vec<u8>> = dir_piped_sql_prefix;
    let mut stdin_hint: Option<String> = None;
    let mut warehouse = settings.catalog;
    let mut tui_startup = crate::tui::TuiStartupMode::Prompt;

    if let Some(ref path) = args.shorthand_file {
        warehouse = None;
        let abs = goose_ir::GlobalContext::current()
            .absolute_path(path)
            .unwrap_or_else(|_| path.clone());
        let source_sql = crate::cli::file_source_sql(&abs);
        crate::cli::bind_file_explore_views(&mut spec, &abs, &source_sql);
    }

    if let Some(ExploreTarget::File(ref path)) = args.explore_target
        && script.is_none()
    {
        if !path.exists() {
            exn::bail!(CliError::invalid_arg(format!(
                "File not found: '{}'",
                path.display()
            )));
        }
        warehouse = None;
        let abs = goose_ir::GlobalContext::current()
            .absolute_path(path)
            .unwrap_or_else(|_| path.clone());
        let source_sql = crate::cli::file_source_sql(&abs);
        crate::cli::bind_file_explore_views(&mut spec, &abs, &source_sql);
        let run_preview = !stdin_is_tty || !stdout_is_tty;
        if run_preview {
            let preview_limit =
                crate::cli::preview_row_limit(settings.max_rows, settings.agent_mode);
            script = Some(match preview_limit {
                Some(n) => format!("FROM {source_sql} LIMIT {n}"),
                None => format!("FROM {source_sql}"),
            });
        } else {
            let preview_sql = match settings.max_rows {
                Some(0) => format!("FROM {source_sql}"),
                Some(n) => format!("FROM {source_sql} LIMIT {n}"),
                None => format!("FROM {source_sql} LIMIT 100"),
            };
            tui_startup = crate::tui::TuiStartupMode::ExploreFile {
                path: abs,
                preview_sql,
            };
        }
    } else if matches!(args.explore_target, Some(ExploreTarget::Dir(_))) && script.is_none() {
        tui_startup = crate::tui::TuiStartupMode::ExploreDir;
    } else if let Some(ref sql_text) = script {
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
    } else if !stdin_is_tty && args.explore_target.is_none() && stdin_inputs == 0 {
        match stdin_sniff::sniff_bare_stdin(args.input_format, settings.memory_limit)? {
            stdin_sniff::BareStdinOutcome::Sql { prefix } => {
                piped_sql_prefix = Some(prefix);
            }
            stdin_sniff::BareStdinOutcome::Data(staged) => {
                if posture != WorkspacePosture::TrustedHost {
                    exn::bail!(CliError::new(
                        goose_ir::ErrorCode::AccessDenied,
                        "Untrusted workspaces cannot use stdin",
                    ));
                }
                stdin_sniff::bind_stdin_views(&mut spec, &staged.source_sql);
                let preview_limit =
                    crate::cli::preview_row_limit(settings.max_rows, settings.agent_mode);
                let preview_sql = match preview_limit {
                    Some(n) => format!("FROM {} LIMIT {n}", staged.source_sql),
                    None => format!("FROM {}", staged.source_sql),
                };
                if args.options.format.is_none()
                    && goose_ir::GlobalContext::current()
                        .non_empty_env("GOOSE_FORMAT")
                        .is_none()
                    && !settings.agent_mode
                    && stdout_is_tty
                {
                    mode.render.format = crate::cli::OutputFormat::Table;
                }
                if !mode.render.agent_mode {
                    stdin_hint = Some(format!(
                        "hint: sniffed {} from stdin as \"_\"; query with: ... | goose \"FROM _ WHERE ...\"",
                        staged.format.label()
                    ));
                }
                script = Some(preview_sql);
                _staged_stdin = Some(staged);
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
        stdin_hint,
        source_name,
        scratch: settings.scratch,
        threads: settings.threads,
        memory_limit: settings.memory_limit,
        cache: settings.cache,
        timeout: settings.timeout,
        max_scan_bytes: settings.max_scan_bytes,
        write_origin: args.write_origin,
        mode,
        tui_startup,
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

pub(crate) async fn run_remote_sql(
    mut remote: client::Remote,
    script: Option<&str>,
    source_name: &str,
    connection_label: String,
    mode: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    if let Some(script) = script {
        for range in split_sql_statement_ranges(script) {
            remote
                .query(&script[range.clone()], &mode)
                .await
                .map_err(|e| CliError::at_source(e, script, range, source_name))?;
        }
        return Ok(());
    }
    let ctx = std::sync::Arc::clone(&remote.ctx);
    spawn_blocking_in_context(&ctx, move || {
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
    stdin_hint: Option<String>,
    source_name: String,
    scratch: Option<std::path::PathBuf>,
    threads: usize,
    memory_limit: Option<usize>,
    cache: goose_io::CacheSettings,
    timeout: Option<std::time::Duration>,
    max_scan_bytes: Option<u64>,
    write_origin: Option<crate::cli::WriteOriginArg>,
    mode: repl::ReplSettings,
    tui_startup: crate::tui::TuiStartupMode,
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
            let mut options = crate::output::RenderOptions {
                terminal: stdout.is_terminal(),
                ..cfg.mode.render.clone()
            };
            let mut out = io::BufWriter::with_capacity(64 * 1024, stdout.lock());
            let mut interrupt = repl::Interrupt::new()?;
            let statements = split_sql_statement_ranges(&script);
            let env_capture = crate::profile::capture_path();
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
            for range in statements {
                let sql = &script[range.clone()];
                if local.edit_workspace(sql, &mut out)? {
                    continue;
                }
                if let Some((mut remote, remote_sql)) = local
                    .remote(sql)
                    .map_err(|e| CliError::at_source(e, &script, range.clone(), &cfg.source_name))?
                {
                    let mut remote_mode = cfg.mode.clone();
                    if let Some(ref dest) = inline_perf_out {
                        remote_mode.render.profile_export = Some(dest.clone());
                    }
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(
                            &remote_sql,
                            &remote_mode,
                            &mut out,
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
                    crate::profile::start().is_ok()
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
                    if !options.agent_mode {
                        crate::output::stderr_line(format_args!(
                            "Exported profile report: {}",
                            dest.display()
                        ))?;
                    }
                }
                options
                    .render_and_export(
                        &result,
                        sql,
                        cfg.mode.profile,
                        Some((&mut out, cfg.mode.explain)),
                    )
                    .map_err(repl::output_error)?;
                cfg.mode.report_time(Some(result.wall_ms))?;
            }
            if let Some(hint) = cfg.stdin_hint {
                crate::output::stderr_line(format_args!("{hint}"))?;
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
            run_interactive_repl_with_startup(
                Connection::local(local, cfg.warehouse.as_deref()),
                "local",
                cfg.mode,
                cfg.tui_startup,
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

/// Blocks until non-TTY `stdin` yields its first byte or reaches EOF for a positional directory
/// target (`goose <directory>`) when deterministic piped execution is requested (`!stdout_is_tty`
/// or explicit `--format`).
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

/// Checks without consuming bytes whether non-TTY `stdin` supplies piped SQL for a positional
/// directory target (`goose <directory>`) when `stdout` is a TTY with no explicit `--format`.
///
/// Regular files (`< script.sql`), `/dev/null`, and closed empty pipes (`POLLHUP`) resolve in
/// `0 ms`. Non-regular open pipes wait up to a short `50 ms` budget so concurrent pipeline writers
/// (`cat script.sql | goose ./warehouse`) do not race startup under CPU load, while open idle
/// subprocess pipes (`stdin=PIPE`) finish promptly without hanging.
fn stdin_has_queued_input() -> bool {
    const PIPE_PROBE_BUDGET_NS: u64 = 50_000_000;

    #[cfg(unix)]
    {
        // SAFETY: `st` is zero-initialized before `fstat` writes descriptor metadata for fd 0.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `STDIN_FILENO` is a valid file descriptor index; errors return `-1`.
        if unsafe { libc::fstat(libc::STDIN_FILENO, &mut st) } == 0
            && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
        {
            return st.st_size > 0;
        }
        let clock = goose_ir::GlobalContext::current();
        let deadline_ns = clock.monotonic_ns().saturating_add(PIPE_PROBE_BUDGET_NS);
        let ready = loop {
            let remaining_ns = deadline_ns.saturating_sub(clock.monotonic_ns());
            let timeout_ms =
                (remaining_ns.saturating_add(999_999) / 1_000_000).min(50) as libc::c_int;
            let mut pfd = libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `pfd` points to one initialized `pollfd` and `timeout_ms` is bounded to `<=
            // 50`.
            let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
            if rc >= 0 {
                break rc;
            }
            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted || remaining_ns == 0
            {
                break 0;
            }
        };
        if ready <= 0 {
            return false;
        }
        let mut avail: libc::c_int = 0;
        // SAFETY: `FIONREAD` writes one `c_int` byte count into `avail` without consuming input.
        unsafe { libc::ioctl(libc::STDIN_FILENO, libc::FIONREAD, &mut avail) == 0 && avail > 0 }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle as _;

        const FILE_TYPE_DISK: u32 = 0x0001;
        const FILE_TYPE_PIPE: u32 = 0x0003;
        unsafe extern "system" {
            fn GetFileType(hFile: *mut core::ffi::c_void) -> u32;
            fn GetFileSizeEx(hFile: *mut core::ffi::c_void, lpFileSize: *mut i64) -> i32;
            fn PeekNamedPipe(
                hNamedPipe: *mut core::ffi::c_void,
                lpBuffer: *mut core::ffi::c_void,
                nBufferSize: u32,
                lpBytesRead: *mut u32,
                lpTotalBytesAvail: *mut u32,
                lpBytesLeftThisMessage: *mut u32,
            ) -> i32;
            fn Sleep(dwMilliseconds: u32);
        }

        let handle = io::stdin().as_raw_handle();
        // SAFETY: `handle` is the process stdin handle queried with read-only Win32 metadata calls.
        match unsafe { GetFileType(handle) } {
            FILE_TYPE_DISK => {
                let mut size: i64 = 0;
                // SAFETY: `size` points to a valid `i64` out-parameter.
                unsafe { GetFileSizeEx(handle, &mut size) != 0 && size > 0 }
            }
            FILE_TYPE_PIPE => {
                let clock = goose_ir::GlobalContext::current();
                let deadline_ns = clock.monotonic_ns().saturating_add(PIPE_PROBE_BUDGET_NS);
                loop {
                    let mut avail: u32 = 0;
                    // SAFETY: null buffer with size 0 queries `avail` without reading or blocking.
                    let ok = unsafe {
                        PeekNamedPipe(
                            handle,
                            core::ptr::null_mut(),
                            0,
                            core::ptr::null_mut(),
                            &mut avail,
                            core::ptr::null_mut(),
                        )
                    };
                    if ok == 0 {
                        return false;
                    }
                    if avail > 0 {
                        return true;
                    }
                    if clock.monotonic_ns() >= deadline_ns {
                        return false;
                    }
                    // SAFETY: sleeps the calling thread for 1 ms within the 50 ms startup budget.
                    unsafe { Sleep(1) };
                }
            }
            _ => false,
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = PIPE_PROBE_BUDGET_NS;
        false
    }
}
