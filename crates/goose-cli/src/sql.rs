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
pub(crate) use self::copy_upload::copy;
use self::copy_upload::describe_remote_column_types;
use self::copy_upload::input_file;
use self::copy_upload::input_format;
use self::copy_upload::parse_inputs;
use self::copy_upload::release;
use self::copy_upload::stage;
use self::copy_upload::stage_typed_csv_as_parquet;
pub use self::local::LocalSql;
use self::workbench::run_interactive_repl;
use crate::cli::SqlArgs;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::platform::prepare_local_warehouse;
use crate::repl;
use crate::workspace;

pub(crate) async fn run(args: SqlArgs) -> exn::Result<(), CliError> {
    run_sql(args, None, None).await
}

async fn run_sql(
    args: SqlArgs,
    format: Option<&str>,
    copy_append_target: Option<&str>,
) -> exn::Result<(), CliError> {
    let stdin_inputs = args.inputs.iter().filter(|s| s.ends_with("=-")).count();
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
    if args.shorthand_directory && !io::stdin().is_terminal() {
        use std::io::BufRead;
        if io::stdin()
            .lock()
            .fill_buf()
            .map_err(repl::output_error)?
            .is_empty()
        {
            exn::bail!(CliError::invalid_arg(
                "A catalog directory needs SQL input. Use goose sql <directory> -c 'SELECT …' or pipe SQL into goose sql <directory>."
            ));
        }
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
    let interactive = script.is_none() && io::stdin().is_terminal() && io::stdout().is_terminal();
    let settings = config::client::ClientSettings::resolve(&args.options, interactive, false)?;
    let target = settings.target()?;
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
    let mut parsed_inputs = parse_inputs(&args.inputs, remote_inputs)?;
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
                settings.workspace.as_deref(),
                args.options.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            (
                client::Remote::from_target(&target)?.with_workspace(spec)?,
                sql[range.clone()].to_owned(),
            )
        } else {
            let posture =
                local_workspace_posture(settings.workspace.is_some(), settings.workspace_explicit)?;
            let spec = workspace::load_with_profile(
                settings.workspace.as_deref(),
                args.options.profile.as_deref(),
                posture.clone(),
            )
            .await?;
            let db = Database::open(
                ":memory:",
                DatabaseOptions::new()
                    .with_workspace(spec)
                    .with_trust_posture(posture.clone()),
            )
            .map_err(CliError::from_dataframe)?;
            let local = LocalSql::new_with_posture(&db, posture)?;
            local.remote_async(&sql[range.clone()]).await?.ok_or_else(|| {
                CliError::invalid_arg(
                    "--detach requires a coordinator. Select --connect, or use a remote catalog.",
                )
            })?
        };
        let result = async {
            stage(&remote, &mut parsed_inputs, &mut coordinator_id, format).await?;
            remote
                .submit_detached(&submit_sql, &parsed_inputs, coordinator_id.as_deref())
                .await
        }
        .await;
        if result.is_err() {
            release(&remote, &parsed_inputs, coordinator_id.as_deref()).await;
        }
        let (reference, state_id) =
            result.map_err(|e| CliError::at_source(e, &sql, range.clone(), &source_name))?;
        let recent = crate::job_ref::RecentJob {
            job_id: reference.id.clone(),
            compute: settings.connection.clone(),
            tag: args.tag.clone(),
            coordinator_id: reference.coordinator.clone(),
            state_id: state_id.clone(),
            submitted_at_ms: 0,
        };
        if let Err(e) = crate::job_ref::record(&crate::job_ref::recent_jobs_path(), recent.clone())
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
    mode.render.headers = !settings.no_header;
    mode.render.agent_mode = settings.agent_mode;
    mode.render.agent_table = settings.agent_table;
    if let Some(max_rows) = settings.max_rows {
        mode.render.max_rows = max_rows;
    } else if settings.agent_table
        || (settings.agent_mode && settings.format != crate::cli::OutputFormat::Agent)
    {
        mode.render.max_rows = crate::output::DEFAULT_AGENT_MAX_ROWS;
    }
    if let Some(dir) = &args.options.common.scratch_dir {
        mode.render.drafts =
            Some(crate::drilldown::prepare(dir).map_err(|e| CliError::invalid_arg(e.to_string()))?);
    }
    mode.timer = settings.timing;
    mode.editor = settings.editor.clone();
    mode.render.color = mode.editor.color;
    mode.render.expanded = settings.expanded;
    mode.render.show_types = settings.show_types;
    mode.render.max_col_width = settings.max_col_width;
    mode.render.float_digits = settings.float_digits;
    if args.options.max_rows.is_some() {
        mode.render.max_rows_explicit = true;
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
                settings.workspace.as_deref(),
                args.options.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            let mut remote = client::Remote::from_target(&target)?.with_workspace(spec)?;
            let mut interrupt = repl::Interrupt::new()?;
            let mut upload_format = format;
            let mut _typed_stage: Vec<tempfile::NamedTempFile> = Vec::new();
            let result = async {
                if let Some(quoted_target) = copy_append_target
                    && let Some(fmt @ ("csv" | "tsv")) = format
                    && let Some(source_path) = parsed_inputs.get("__goose_upload").cloned()
                {
                    let column_types =
                        describe_remote_column_types(&mut remote, quoted_target).await;
                    if !column_types.is_empty() {
                        let fmt_owned = fmt.to_owned();
                        let (parquet_tmp, stdin_tmp) = spawn_blocking_in_context(move || {
                            stage_typed_csv_as_parquet(&source_path, &fmt_owned, column_types)
                        })
                        .await
                        .map_err(|e| CliError::internal(format!("Upload staging failed: {e}")))??;
                        let parquet_path = parquet_tmp.path().to_string_lossy().into_owned();
                        _typed_stage.push(parquet_tmp);
                        if let Some(tmp) = stdin_tmp {
                            _typed_stage.push(tmp);
                        }
                        parsed_inputs.insert("__goose_upload".to_owned(), parquet_path);
                        upload_format = Some("parquet");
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
                let mut out = io::BufWriter::new(io::stdout());
                for range in statements {
                    let elapsed = remote
                        .query_timed_with_inputs(
                            &sql[range.clone()],
                            &parsed_inputs,
                            coordinator_id.as_deref(),
                            &mode,
                            &mut out,
                            Some(&mut interrupt),
                        )
                        .await
                        .map_err(|e| CliError::at_source(e, sql, range.clone(), &source_name))?;
                    out.flush().map_err(CliError::from_output)?;
                    mode.report_time(elapsed)?;
                }
                Ok(())
            }
            .await;
            release(&remote, &parsed_inputs, coordinator_id.as_deref()).await;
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
        return run_remote_sql(
            &target,
            workspace::load_with_profile(
                settings.workspace.as_deref(),
                args.options.profile.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?,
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
        settings.workspace.as_deref(),
        args.options.profile.as_deref(),
        posture.clone(),
    )
    .await?;
    let job_cache = crate::job_ref::ResultCache::new(&settings.cache);
    let files = &args.options.remote.files;
    let mut staged = Vec::new();
    for input in parsed_inputs.values_mut() {
        if input == "-"
            || format.is_some_and(|f| !input.to_ascii_lowercase().ends_with(&format!(".{f}")))
        {
            let ext = input_format(input, format)?;
            let mut file = tempfile::Builder::new()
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
            let path = crate::job::local_result_file(input, files, &job_cache).await?;
            *input = path.to_string_lossy().into_owned();
        }
    }
    if let Some(quoted_target) = copy_append_target
        && let Some(fmt @ ("csv" | "tsv")) = format
        && let Some(input) = parsed_inputs.remove("__goose_upload")
    {
        let path = goose_ir::GlobalContext::current()
            .absolute_path(std::path::Path::new(&input))
            .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
        let reader = if fmt == "tsv" { "read_tsv" } else { "read_csv" };
        let escaped = path.to_string_lossy().replace('\'', "''");
        script = Some(format!(
            "INSERT INTO {quoted_target} BY NAME SELECT * FROM {reader}('{escaped}')"
        ));
    }
    crate::drilldown::add_inputs(&mut spec, parsed_inputs, mode.render.drafts.as_deref())?;
    crate::job::bind_job_tables(&mut spec, files, &job_cache).await?;
    if let Some(sql) = script.take() {
        script = Some(crate::job::bind_job_functions(sql, files, &job_cache).await?);
    }
    run_local_sql(LocalSqlConfig {
        posture,
        warehouse: settings.catalog,
        spec,
        script,
        sql_from_stdin,
        source_name,
        scratch: settings.scratch,
        threads: settings.threads,
        memory_limit: settings.memory_limit,
        cache: settings.cache,
        mode,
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

pub(crate) fn spawn_blocking_in_context<F, T>(f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        f()
    })
}

pub(crate) async fn run_remote_sql(
    target: &config::CoordinatorTarget,
    spec: WorkspaceSpec,
    script: Option<&str>,
    source_name: &str,
    connection_label: String,
    mode: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    let mut remote = client::Remote::from_target(target)?.with_workspace(spec)?;
    if let Some(script) = script {
        for range in split_sql_statement_ranges(script) {
            remote
                .query(&script[range.clone()], &mode)
                .await
                .map_err(|e| CliError::at_source(e, script, range, source_name))?;
        }
        return Ok(());
    }
    spawn_blocking_in_context(move || {
        run_interactive_repl(Connection::remote(remote), &connection_label, mode)
    })
    .await
    .map_err(|e| CliError::internal(format!("Remote REPL failed: {e}")))?
}

struct LocalSqlConfig {
    posture: WorkspacePosture,
    warehouse: Option<String>,
    spec: WorkspaceSpec,
    script: Option<String>,
    sql_from_stdin: bool,
    source_name: String,
    scratch: Option<std::path::PathBuf>,
    threads: usize,
    memory_limit: Option<usize>,
    cache: goose_io::CacheSettings,
    mode: repl::ReplSettings,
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
    spawn_blocking_in_context(move || {
        let global = goose_ir::GlobalContext::current();
        let mut db_opts = DatabaseOptions::new()
            .with_workspace(cfg.spec)
            .with_trust_posture(cfg.posture.clone())
            .with_cache_settings(cache)
            .with_num_threads(num_threads);
        db_opts.scratch_dir = scratch_dir;
        db_opts.memory_limit_bytes = memory_limit_bytes;
        let db = Database::open(cfg.warehouse.as_deref().unwrap_or(":memory:"), db_opts)
            .map_err(CliError::from_dataframe)?;
        let local = LocalSql::new_with_posture(&db, cfg.posture)?;
        local
            .session
            .set_stdin_available(cfg.script.is_some() && !cfg.sql_from_stdin);
        if let Some(script) = cfg.script {
            let stdout = io::stdout();
            let options = crate::output::RenderOptions {
                terminal: stdout.is_terminal(),
                ..cfg.mode.render.clone()
            };
            let mut out = io::BufWriter::with_capacity(64 * 1024, stdout.lock());
            let mut interrupt = repl::Interrupt::new()?;
            let statements = split_sql_statement_ranges(&script);
            let capture = crate::profile::capture_path();
            if capture.is_some() && statements.len() != 1 {
                exn::bail!(CliError::invalid_arg(
                    "profiling requires one SQL statement"
                ));
            }
            for range in statements {
                let sql = &script[range.clone()];
                if local.edit_workspace(sql, &mut out)? {
                    continue;
                }
                if let Some((mut remote, remote_sql)) = local
                    .remote(sql)
                    .map_err(|e| CliError::at_source(e, &script, range.clone(), &cfg.source_name))?
                {
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(
                            &remote_sql,
                            &cfg.mode,
                            &mut out,
                            Some(&mut interrupt),
                        ))
                        .map_err(|e| CliError::at_source(e, &script, range, &cfg.source_name))?;
                    local.invalidate_catalog();
                    out.flush().map_err(repl::output_error)?;
                    cfg.mode.report_time(elapsed)?;
                    continue;
                }
                if capture.is_some() {
                    crate::profile::start().map_err(CliError::internal)?;
                }
                let result = local.execute_interruptible(sql, &cfg.mode, &mut interrupt);
                if let Some(path) = &capture {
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
                let result =
                    result.map_err(|e| CliError::at_source(e, &script, range, &cfg.source_name))?;
                if let Some(path) = capture
                    .as_ref()
                    .filter(|_| global.env_var("GOOSE_PROFILE_SAVE_SQL").as_deref() == Some("1"))
                {
                    std::fs::write(path.join("query.sql"), sql).map_err(repl::output_error)?;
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
            Ok(())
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
