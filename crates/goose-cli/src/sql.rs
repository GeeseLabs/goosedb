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

use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::split_sql_statement_ranges;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::Session;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use parking_lot::Mutex;

use crate::cli::SqlArgs;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::output::QueryOutput;
use crate::platform::prepare_local_warehouse;
use crate::repl;
use crate::workspace;

pub(crate) async fn copy(args: crate::cli::CopyArgs) -> exn::Result<(), CliError> {
    if args.source != "-" && !std::path::Path::new(&args.source).is_file() {
        exn::bail!(CliError::invalid_arg(
            "Expected a local input file or - for stdin"
        ));
    }
    let target = &args.target;
    if target.split('.').count() > 3 || !target.split('.').all(crate::drilldown::identifier) {
        exn::bail!(CliError::invalid_arg(
            "Expected a table name with up to three identifier parts"
        ));
    }
    let quoted_target = target
        .split('.')
        .map(|part| format!(r#""{part}""#))
        .collect::<Vec<_>>()
        .join(".");
    let prefix = if args.append {
        format!("INSERT INTO {quoted_target} BY NAME")
    } else {
        let replace = if args.overwrite { " OR REPLACE" } else { "" };
        format!("CREATE{replace} TABLE {quoted_target} AS")
    };
    let format = input_format(&args.source, args.format.as_deref())?;
    let sql = SqlArgs {
        command: Some(format!("{prefix} SELECT * FROM __goose_upload")),
        inputs: vec![format!("__goose_upload={}", args.source)],
        options: crate::cli::SqlOptions {
            remote: args.remote,
            workspace: args.workspace,
            ..Default::default()
        },
        ..Default::default()
    };
    run_sql(
        sql,
        Some(&format),
        args.append.then_some(quoted_target.as_str()),
    )
    .await
}

async fn describe_remote_column_types(
    remote: &mut client::Remote,
    quoted_target: &str,
) -> std::collections::BTreeMap<String, goose_ir::DataType> {
    let cancel = AtomicBool::new(false);
    let mut column_types = std::collections::BTreeMap::new();
    let Ok(client::RemoteStructuredOutcome::Output(output)) = remote
        .execute_structured(
            &format!("DESCRIBE {quoted_target}"),
            &cancel,
            &mut |_, _, _| {},
        )
        .await
    else {
        return column_types;
    };
    for batch in &output.batches {
        for row in 0..batch.num_rows {
            let values = batch.get_row(row);
            if let [
                goose_ir::ScalarValue::Utf8(name),
                goose_ir::ScalarValue::Utf8(ty),
                ..,
            ] = values.as_slice()
                && let Ok(dt) = goose_io::TextScanOptions::parse_column_type(ty)
            {
                column_types.insert(name.clone(), dt);
            }
        }
    }
    column_types
}

fn stage_typed_csv_as_parquet(
    source_path: &str,
    format: &str,
    column_types: std::collections::BTreeMap<String, goose_ir::DataType>,
) -> exn::Result<(tempfile::NamedTempFile, Option<tempfile::NamedTempFile>), CliError> {
    use goose_io::TableSource as _;

    let text_format = match format {
        "tsv" => goose_io::TextFormat::Tsv,
        _ => goose_io::TextFormat::Csv,
    };
    let mut stdin_tmp = None;
    let csv_path = if source_path == "-" {
        let mut file = tempfile::Builder::new()
            .suffix(&format!(".{format}"))
            .tempfile()
            .map_err(repl::output_error)?;
        std::io::copy(&mut input_file(source_path)?, &mut file).map_err(repl::output_error)?;
        let path = file.path().to_string_lossy().into_owned();
        stdin_tmp = Some(file);
        path
    } else {
        source_path.to_owned()
    };
    let options = goose_io::TextScanOptions {
        column_types,
        allow_unmatched_column_types: true,
        ..Default::default()
    };
    let source = goose_io::TextTableSource::open_locations_with_options(
        "__goose_upload",
        vec![csv_path],
        Some(text_format),
        options,
        Default::default(),
    )
    .map_err(CliError::from_io)?;
    let parquet_tmp = tempfile::Builder::new()
        .suffix(".parquet")
        .tempfile()
        .map_err(repl::output_error)?;
    let schema = source.schema();
    let mut writer = goose_io::StreamingParquetWriter::new(parquet_tmp.path(), schema, 65_536)
        .map_err(CliError::from_io)?;
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 65_536))
        .map_err(CliError::from_io)?;
    for morsel in &morsels {
        for batch in source
            .read_morsel(morsel, 65_536)
            .map_err(CliError::from_io)?
        {
            writer.write_batch(&batch).map_err(CliError::from_io)?;
        }
    }
    writer.finish().map_err(CliError::from_io)?;
    Ok((parquet_tmp, stdin_tmp))
}

fn input_format(path: &str, explicit: Option<&str>) -> exn::Result<String, CliError> {
    let ext = explicit
        .or_else(|| std::path::Path::new(path).extension()?.to_str())
        .unwrap_or(if path == "-" { "csv" } else { "" })
        .to_ascii_lowercase();
    if !matches!(
        ext.as_str(),
        "parquet" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose"
    ) {
        exn::bail!(CliError::invalid_arg(
            "Unsupported input format. Specify --format parquet, csv, tsv, json, jsonl, ndjson or goose"
        ));
    }
    Ok(ext)
}

fn input_file(path: &str) -> exn::Result<std::fs::File, CliError> {
    let file = if path == "-" {
        #[cfg(unix)]
        {
            use std::os::fd::AsFd;
            io::stdin()
                .as_fd()
                .try_clone_to_owned()
                .map(std::fs::File::from)
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsHandle;
            io::stdin()
                .as_handle()
                .try_clone_to_owned()
                .map(std::fs::File::from)
        }
    } else {
        std::fs::File::open(path)
    };
    file.map_err(|e| CliError::invalid_arg(format!("Cannot read input {path}: {e}")).into())
}

type Inputs = std::collections::BTreeMap<String, String>;

async fn release(remote: &client::Remote, inputs: &Inputs, coordinator: Option<&str>) {
    for id in inputs.values().filter_map(|s| s.strip_prefix("upload:")) {
        let _ = remote
            .call_on(
                reqwest::Method::DELETE,
                &format!("/api/v1/uploads/{id}"),
                None,
                coordinator,
            )
            .await;
    }
}

async fn stage(
    remote: &client::Remote,
    inputs: &mut Inputs,
    coordinator: &mut Option<String>,
    format: Option<&str>,
) -> exn::Result<(), CliError> {
    for path in inputs.values_mut() {
        if format.is_none() && path != "-" && !std::path::Path::new(path).is_file() {
            continue;
        }
        let fmt = input_format(path, format)?;
        let (id, owner) = remote
            .upload(input_file(path)?, &fmt, coordinator.as_deref())
            .await?;
        *coordinator = Some(owner);
        *path = format!("upload:{id}");
    }
    Ok(())
}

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

fn parse_inputs(
    raw: &[String],
    remote: bool,
) -> exn::Result<std::collections::BTreeMap<String, String>, CliError> {
    let mut map = std::collections::BTreeMap::new();
    for entry in raw {
        let Some((alias, id_str)) = entry.split_once('=') else {
            exn::bail!(CliError::invalid_arg("Expected --input ALIAS=FILE_OR_ID"));
        };
        if !crate::drilldown::identifier(alias) || id_str.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Expected --input ALIAS=FILE_OR_ID with an SQL identifier"
            ));
        }
        let local = id_str == "-" || std::path::Path::new(id_str).is_file();
        let id_str = if remote && !local && crate::job_ref::JobSpec::is_reference_syntax(id_str) {
            crate::job_ref::lookup(id_str)?.job_id
        } else {
            id_str.to_owned()
        };
        if remote && !local && !goose_control::jobs::is_valid_job_id(&id_str) {
            exn::bail!(CliError::invalid_arg("Invalid --input job ID"));
        }
        if map.insert(alias.to_ascii_lowercase(), id_str).is_some() {
            exn::bail!(CliError::invalid_arg(format!(
                "Duplicate --input alias '{alias}'"
            )));
        }
    }
    Ok(map)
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

fn spawn_blocking_in_context<F, T>(f: F) -> tokio::task::JoinHandle<T>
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

pub struct LocalSql {
    posture: WorkspacePosture,
    pub session: Session,
    pub baseline: WorkspaceSpec,
    layers: Mutex<workspace::SessionSettings>,
    pub catalog: Mutex<Option<(fastant::Instant, repl::CatalogSnapshot)>>,
}

impl LocalSql {
    pub fn new(db: &Arc<Database>) -> exn::Result<Arc<Self>, CliError> {
        Self::new_with_posture(db, WorkspacePosture::TrustedHost)
    }

    pub(crate) fn new_with_posture(
        db: &Arc<Database>,
        posture: WorkspacePosture,
    ) -> exn::Result<Arc<Self>, CliError> {
        let session = db
            .session(Default::default())
            .map_err(CliError::from_dataframe)?;
        Ok(Arc::new(Self {
            posture,
            layers: Mutex::new(workspace::SessionSettings {
                baseline: session.workspace().defaults,
                ..Default::default()
            }),
            baseline: session.workspace(),
            session,
            catalog: Mutex::new(None),
        }))
    }

    async fn remote_async(
        &self,
        sql: &str,
    ) -> exn::Result<Option<(client::Remote, String)>, CliError> {
        let Some(route) = self
            .session
            .remote_route(sql)
            .map_err(CliError::from_dataframe)?
        else {
            return Ok(None);
        };
        let (prepared_sql, wire_workspace) = self
            .session
            .prepare_remote_sql(sql, &route)
            .map_err(CliError::from_dataframe)?;
        let spec = self.session.workspace();
        let remote = client::Remote::from_workspace_route(
            &route.endpoint,
            route.auth.as_deref(),
            &spec,
            &self.posture,
        )
        .await?
        .with_workspace(wire_workspace)?;
        Ok(Some((remote, prepared_sql)))
    }

    fn remote(&self, sql: &str) -> exn::Result<Option<(client::Remote, String)>, CliError> {
        tokio::runtime::Handle::current().block_on(self.remote_async(sql))
    }

    pub fn execute(
        &self,
        sql: &str,
        explain: bool,
        interrupted: &AtomicBool,
    ) -> exn::Result<QueryOutput, CliError> {
        let _query = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Query);
        let check_interrupt = || -> exn::Result<(), CliError> {
            if interrupted.load(Ordering::Acquire) {
                exn::bail!(CliError::interrupted());
            }
            Ok(())
        };
        check_interrupt()?;
        let first_word = repl::first_sql_word(sql).unwrap_or_default();
        let plans = if explain && !first_word.eq_ignore_ascii_case("explain") {
            match self.session.query(&format!("EXPLAIN VERBOSE {sql}"), &[]) {
                Ok(plan) => plan
                    .explain_text()
                    .unwrap_or("Direct SQL statement")
                    .to_owned(),
                Err(error) if error.code == goose_ir::ErrorCode::Cancelled => {
                    exn::bail!(CliError::interrupted());
                }
                Err(_) => "Direct SQL statement".to_owned(),
            }
        } else {
            String::new()
        };
        check_interrupt()?;
        let started = fastant::Instant::now();
        let stream = self
            .session
            .query(sql, &[])
            .map_err(CliError::from_dataframe)?;
        let schema = stream.schema().clone();
        let explain_text = stream.explain_text().map(str::to_owned);
        let (batches, profile) = stream
            .collect_with_profile()
            .map_err(CliError::from_dataframe)?;
        if !["select", "show", "describe", "explain"]
            .iter()
            .any(|word| first_word.eq_ignore_ascii_case(word))
            || profile.sink_summary.is_some()
        {
            self.invalidate_catalog();
        }
        Ok(QueryOutput {
            query_id: goose_control::jobs::new_job_id(),
            routing_mode: goose_control::RoutingMode::LocalScaleUp,
            wall_ms: started.elapsed().as_secs_f64() * 1000.0,
            total_rows: batches
                .iter()
                .map(goose_vector::RowVector::active_rows)
                .sum(),
            bytes_scanned: goose_control::aggregate_bytes_scanned(&profile),
            pruned_files: profile.aggregate_pruned_files(),
            file_counts_incomplete: profile.aggregate_file_counts_incomplete(),
            pruned_row_groups: profile.aggregate_pruned_row_groups(),
            profile: goose_control::execution_profile_to_dto(&profile),
            sink_summary: profile
                .sink_summary
                .as_ref()
                .map(goose_io::SinkCommitSummary::from_commit_info),
            schema,
            batches,
            plans,
            explain_text,
        })
    }
    fn execute_interruptible(
        self: &Arc<Self>,
        sql: &str,
        mode: &repl::ReplSettings,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<QueryOutput, CliError> {
        let local = self.clone();
        let sql = sql.to_owned();
        let interrupted = Arc::new(AtomicBool::new(false));
        let signal = interrupted.clone();
        let explain = mode.explain;
        let mut query = spawn_blocking_in_context(move || local.execute(&sql, explain, &signal));
        let mut progress = repl::ProgressLine::new(mode.editor.color);
        tokio::runtime::Handle::current().block_on(async {
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_millis(151), Duration::from_millis(105));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
            tokio::select! {
                biased;
                received = interrupt.recv() => {
                    interrupted.store(true, Ordering::Release);
                    loop {
                        self.session.cancel();
                        tokio::select! {
                            _ = &mut query => break,
                            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                        }
                    }
                    received?;
                    exn::bail!(CliError::interrupted());
                }
                result = &mut query => {
                    let output = result.map_err(|err| CliError::internal(format!("Query task failed: {err}")))??;
                    if progress.enabled() { progress.finish(&self.session.progress()); }
                    return Ok(output);
                }
                    _ = tick.tick(), if progress.enabled() => progress.update(&self.session.progress()),
                }
            }
        })
    }

    pub fn edit_workspace(&self, text: &str, out: &mut dyn Write) -> exn::Result<bool, CliError> {
        let mut saved = self.layers.lock();
        let mut layers = saved.clone();
        let handled = workspace::edit(
            text,
            &self.session.workspace(),
            &self.baseline,
            &mut layers,
            self.posture.clone(),
            out,
            |spec| {
                self.session
                    .set_workspace(&spec)
                    .map_err(CliError::from_dataframe)?;
                self.invalidate_catalog();
                Ok(())
            },
        )?;
        *saved = layers;
        Ok(handled)
    }

    fn invalidate_catalog(&self) {
        self.catalog.lock().take();
    }

    pub fn catalog_snapshot(&self) -> repl::CatalogSnapshot {
        let mut cache = self.catalog.lock();
        if let Some((_, snapshot)) = cache
            .as_ref()
            .filter(|(time, _)| time.elapsed() < Duration::from_secs(30))
        {
            return snapshot.clone();
        }
        let snapshot = repl::CatalogSnapshot::local(&self.session);
        *cache = Some((fastant::Instant::now(), snapshot.clone()));
        snapshot
    }
}

enum Connection {
    Local { sql: Arc<LocalSql>, label: String },
    Remote(Box<client::RemoteCatalogCache>),
}

impl Connection {
    fn local(sql: Arc<LocalSql>, warehouse: Option<&str>) -> Self {
        let redacted = warehouse
            .filter(|v| !matches!(*v, "" | ":memory:"))
            .map(goose_io::redact_uri)
            .unwrap_or_else(|| "memory".into());
        let name = std::path::Path::new(&redacted)
            .file_name()
            .and_then(|p| p.to_str())
            .unwrap_or(&redacted);
        Self::Local {
            sql,
            label: format!("local:{name}"),
        }
    }

    fn remote(sql: client::Remote) -> Self {
        Self::Remote(Box::new(client::RemoteCatalogCache::new(
            sql,
            &tokio::runtime::Handle::current(),
        )))
    }

    fn label(&self) -> String {
        let (label, db) = match self {
            Self::Local { sql, label } => {
                let active = sql.session.current_catalog().map(|cat| {
                    match sql.session.current_namespace() {
                        Some(ns) => format!("{cat}.{ns}"),
                        None => cat,
                    }
                });
                (
                    label.clone(),
                    active.or_else(|| sql.session.workspace().defaults.catalog),
                )
            }
            Self::Remote(cache) => (
                format!("remote:{}", cache.remote.label()),
                cache.remote.active_catalog_display(),
            ),
        };
        format!("{label}/{}", db.as_deref().unwrap_or("default"))
            .chars()
            .filter(|c| !c.is_control())
            .collect()
    }

    fn catalog(&self) -> repl::CatalogSnapshot {
        match self {
            Self::Local { sql, .. } => sql.catalog_snapshot(),
            Self::Remote(cache) => cache.snapshot(),
        }
    }

    fn open(args: &str, interrupt: &mut repl::Interrupt) -> exn::Result<Self, CliError> {
        let words = connection_words(args)?;
        let (target, flags) = words
            .split_first()
            .ok_or_else(|| CliError::invalid_arg(".connect requires a target"))?;
        let token = match flags {
            [] => None,
            [flag, value] if flag == "--token" => Some(value.clone()),
            [flag, value] if flag == "--token-file" => {
                Some(config::read_token(&repl::expand_path(value))?)
            }
            _ => exn::bail!(CliError::invalid_arg(
                "Expected .connect <target> [--token <token> | --token-file <path>]"
            )),
        };
        if let Some(resolved) = crate::config::client::resolve_remote_target(
            target,
            token.clone(),
            &crate::cli::ConfigFiles::default(),
        )? {
            let remote = client::Remote::from_target(&resolved)?;
            tokio::runtime::Handle::current().block_on(async {
                tokio::select! {
                    result = remote.check_connection() => result,
                    received = interrupt.recv() => { received?; Err(CliError::interrupted().into()) }
                }
            })?;
            return Ok(Self::remote(remote));
        }
        if token.is_some()
            || (target.contains("://") && !goose_sample::is_sample_uri(target))
            || target.is_empty()
        {
            exn::bail!(CliError::invalid_arg(
                "Expected a local path, local, :memory:, http(s)://URL, flock://<name>, or [connection.<name>]"
            ));
        }
        let target_raw = if target.eq_ignore_ascii_case("local") {
            ":memory:"
        } else {
            target.as_str()
        };
        let path = repl::expand_path(target_raw);
        let target = path
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 database path"))?;
        if target != ":memory:" {
            prepare_local_warehouse(Some(target), true)?;
        }
        let db = Database::open(target, Default::default()).map_err(CliError::from_dataframe)?;
        Ok(Self::local(LocalSql::new(&db)?, Some(target)))
    }

    fn execute(
        &mut self,
        text: &str,
        mode: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<Option<f64>, CliError> {
        if let Some((_, args)) = text
            .trim()
            .trim_end_matches(';')
            .split_once(char::is_whitespace)
            .filter(|(word, _)| word.eq_ignore_ascii_case(".connect"))
        {
            *self = Self::open(args, interrupt)?;
            return Ok(None);
        }
        if text
            .trim()
            .trim_end_matches(';')
            .eq_ignore_ascii_case(".connect")
        {
            exn::bail!(CliError::invalid_arg(".connect requires a target"));
        }
        match self {
            Self::Local { sql, .. } => {
                if sql.edit_workspace(text, out)? {
                    return Ok(None);
                }
                if let Some((mut remote, remote_sql)) = sql.remote(text)? {
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(&remote_sql, mode, out, Some(interrupt)))?;
                    sql.invalidate_catalog();
                    return Ok(elapsed);
                }
                let result = sql.execute_interruptible(text, mode, interrupt)?;
                mode.render
                    .render_and_export(&result, text, mode.profile, Some((out, mode.explain)))
                    .map_err(repl::output_error)?;
                Ok(Some(result.wall_ms))
            }
            Self::Remote(catalog) => {
                let sql = &mut catalog.remote;
                let result = tokio::runtime::Handle::current().block_on(sql.query_timed(
                    text,
                    mode,
                    out,
                    Some(interrupt),
                ))?;
                if result.is_none()
                    || repl::first_sql_word(text).is_some_and(|w| {
                        ["CREATE", "DROP", "ALTER", "CALL"]
                            .iter()
                            .any(|verb| w.eq_ignore_ascii_case(verb))
                    })
                {
                    catalog.reset();
                }
                Ok(result)
            }
        }
    }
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

pub(crate) fn connection_words(input: &str) -> exn::Result<Vec<String>, CliError> {
    let mut words = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_whitespace() {
            continue;
        }
        let mut word = String::new();
        if matches!(ch, '\'' | '"') {
            loop {
                match chars.next() {
                    Some(c) if c == ch => break,
                    Some(c) => word.push(c),
                    None => exn::bail!(CliError::invalid_arg("Unclosed quoted argument")),
                }
            }
            if chars.peek().is_some_and(|c| !c.is_whitespace()) {
                exn::bail!(CliError::invalid_arg(
                    "Expected whitespace after quoted argument"
                ));
            }
        } else {
            word.push(ch);
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                word.push(c);
            }
        }
        words.push(word);
    }
    Ok(words)
}

fn connection_catalog_names(connection: &Connection) -> Vec<String> {
    let workspace = match connection {
        Connection::Local { sql, .. } => sql.session.workspace(),
        Connection::Remote(cache) => cache.remote.workspace().clone(),
    };
    let mut names = workspace.catalogs.keys().cloned().collect::<Vec<_>>();
    if !workspace.catalogs.contains_key("sample") {
        names.push("sample".to_owned());
    }
    names
}

fn open_connection_cancellable(
    args: &str,
    cancel: &AtomicBool,
) -> exn::Result<Connection, CliError> {
    let words = connection_words(args)?;
    let (target, flags) = words
        .split_first()
        .ok_or_else(|| CliError::invalid_arg(".connect requires a target"))?;
    let token = match flags {
        [] => None,
        [flag, value] if flag == "--token" => Some(value.clone()),
        [flag, value] if flag == "--token-file" => {
            Some(config::read_token(&repl::expand_path(value))?)
        }
        _ => exn::bail!(CliError::invalid_arg(
            "Expected .connect <target> [--token <token> | --token-file <path>]"
        )),
    };
    if cancel.load(Ordering::Acquire) {
        exn::bail!(CliError::interrupted());
    }
    if let Some(resolved) = crate::config::client::resolve_remote_target(
        target,
        token.clone(),
        &crate::cli::ConfigFiles::default(),
    )? {
        let remote = client::Remote::from_target(&resolved)?;
        tokio::runtime::Handle::current().block_on(remote.check_connection())?;
        return Ok(Connection::remote(remote));
    }
    if token.is_some()
        || (target.contains("://") && !goose_sample::is_sample_uri(target))
        || target.is_empty()
    {
        exn::bail!(CliError::invalid_arg(
            "Expected a local path, local, :memory:, http(s)://URL, flock://<name>, or [connection.<name>]"
        ));
    }
    let target_raw = if target.eq_ignore_ascii_case("local") {
        ":memory:"
    } else {
        target.as_str()
    };
    let path = repl::expand_path(target_raw);
    let target = path
        .to_str()
        .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 database path"))?;
    if target != ":memory:" {
        prepare_local_warehouse(Some(target), true)?;
    }
    let db = Database::open(target, Default::default()).map_err(CliError::from_dataframe)?;
    Ok(Connection::local(LocalSql::new(&db)?, Some(target)))
}

fn execute_workbench_sql(
    connection: &mut Connection,
    sql: &str,
    explain: bool,
    table_pattern: Option<String>,
    plan_only: bool,
    cancel: &AtomicBool,
    progress_tx: &std::sync::mpsc::Sender<(goose_dataframe::ExecutionProgressSnapshot, u64)>,
) -> crate::tui::app::BackendEvent {
    let run_single = |conn: &mut Connection,
                      stmt: &str,
                      stmt_explain: bool|
     -> exn::Result<Option<(Option<QueryOutput>, String)>, CliError> {
        if cancel.load(Ordering::Acquire) {
            exn::bail!(CliError::interrupted());
        }
        let effective_sql = if plan_only
            && !repl::first_sql_word(stmt).is_some_and(|w| w.eq_ignore_ascii_case("EXPLAIN"))
        {
            format!("EXPLAIN VERBOSE {stmt}")
        } else {
            stmt.to_owned()
        };
        match conn {
            Connection::Local { sql: local, .. } => {
                let mut msg_buf = Vec::new();
                if !plan_only && local.edit_workspace(&effective_sql, &mut msg_buf)? {
                    return Ok(Some((None, String::from_utf8_lossy(&msg_buf).into_owned())));
                }
                if let Some((mut remote, remote_sql)) = local.remote(&effective_sql)? {
                    let tx = progress_tx.clone();
                    let outcome = tokio::runtime::Handle::current().block_on(
                        remote.execute_structured(&remote_sql, cancel, &mut |snap, w, _| {
                            let _ = tx.send((snap.clone(), w));
                        }),
                    )?;
                    local.invalidate_catalog();
                    return match outcome {
                        client::RemoteStructuredOutcome::Output(out) => {
                            Ok(Some((Some(*out), String::new())))
                        }
                        client::RemoteStructuredOutcome::Message(msg) => Ok(Some((None, msg))),
                    };
                }
                let output = local.execute(&effective_sql, stmt_explain, cancel)?;
                Ok(Some((Some(output), String::new())))
            }
            Connection::Remote(cache) => {
                let tx = progress_tx.clone();
                let outcome = tokio::runtime::Handle::current().block_on(
                    cache
                        .remote
                        .execute_structured(&effective_sql, cancel, &mut |snap, w, _| {
                            let _ = tx.send((snap.clone(), w));
                        }),
                )?;
                if matches!(outcome, client::RemoteStructuredOutcome::Message(_))
                    || repl::first_sql_word(&effective_sql).is_some_and(|w| {
                        ["CREATE", "DROP", "ALTER", "CALL"]
                            .iter()
                            .any(|verb| w.eq_ignore_ascii_case(verb))
                    })
                {
                    cache.reset();
                }
                match outcome {
                    client::RemoteStructuredOutcome::Output(out) => {
                        Ok(Some((Some(*out), String::new())))
                    }
                    client::RemoteStructuredOutcome::Message(msg) => Ok(Some((None, msg))),
                }
            }
        }
    };

    let mut messages = Vec::new();
    let mut last_output: Option<QueryOutput> = None;
    let mut catalog_dirty = false;

    let offset = if crate::workspace::is_declaration(sql) {
        repl::helper::declaration_prefix(sql, true)
    } else {
        0
    };
    if offset > 0 {
        let decl = sql[..offset].trim();
        match run_single(connection, decl, false) {
            Ok(Some((Some(out), _))) => {
                catalog_dirty = true;
                last_output = Some(out);
            }
            Ok(Some((None, msg))) => {
                catalog_dirty = true;
                if !msg.trim().is_empty() {
                    messages.push(msg);
                }
            }
            Ok(None) => {
                catalog_dirty = true;
            }
            Err(err) => {
                return crate::tui::app::BackendEvent::SqlError(err);
            }
        }
    }

    let tail = &sql[offset..];
    if !tail.trim().is_empty() {
        let ranges = split_sql_statement_ranges(tail);
        let stmts: Vec<(std::ops::Range<usize>, &str)> = if ranges.is_empty() {
            let trimmed = tail.trim();
            let cleaned = if repl::helper::ends_with_expanded_terminator(trimmed) {
                trimmed[..trimmed.len() - 2].trim_end()
            } else {
                trimmed
            };
            vec![(offset..sql.len(), cleaned)]
        } else {
            ranges
                .into_iter()
                .map(|r| {
                    let abs = r.start + offset..r.end + offset;
                    let raw = sql[abs.clone()].trim();
                    let cleaned = if repl::helper::ends_with_expanded_terminator(raw) {
                        raw[..raw.len() - 2].trim_end()
                    } else {
                        raw
                    };
                    (abs, cleaned)
                })
                .collect()
        };

        for (range, stmt) in stmts {
            if stmt.is_empty() {
                continue;
            }
            let maybe_ddl = repl::first_sql_word(stmt).is_some_and(|w| {
                !["SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "SUMMARIZE"]
                    .iter()
                    .any(|ro| w.eq_ignore_ascii_case(ro))
            });
            match run_single(connection, stmt, explain) {
                Ok(Some((Some(out), _))) => {
                    if maybe_ddl || out.sink_summary.is_some() {
                        catalog_dirty = true;
                    }
                    last_output = Some(out);
                }
                Ok(Some((None, msg))) => {
                    catalog_dirty = true;
                    if !msg.trim().is_empty() {
                        messages.push(msg);
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    let located = CliError::at_source(err, sql, range, "SQL");
                    return crate::tui::app::BackendEvent::SqlError(located);
                }
            }
        }
    }

    if catalog_dirty {
        match connection {
            Connection::Local { sql, .. } => sql.invalidate_catalog(),
            Connection::Remote(cache) => cache.reset(),
        }
    }
    let snapshot = catalog_dirty.then(|| connection.catalog());
    let connection_label = connection.label();
    let catalogs = connection_catalog_names(connection);

    if let Some(output) = last_output {
        crate::tui::app::BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output: Arc::new(output),
            table_pattern,
            plan_only,
            catalog: snapshot,
            connection_label,
            catalogs,
        }
    } else {
        crate::tui::app::BackendEvent::Message {
            text: messages.join("\n"),
            catalog: snapshot,
            connection_label,
            catalogs,
        }
    }
}

struct ConnectionWorkbenchDriver {
    connection: Option<Connection>,
    last_label: String,
    last_catalogs: Vec<String>,
    last_snapshot: repl::CatalogSnapshot,
    active_local: Option<Arc<LocalSql>>,
    cancel_flag: Arc<AtomicBool>,
    done_rx: Option<std::sync::mpsc::Receiver<(Connection, crate::tui::app::BackendEvent)>>,
    progress_rx:
        Option<std::sync::mpsc::Receiver<(goose_dataframe::ExecutionProgressSnapshot, u64)>>,
    pending: std::collections::VecDeque<crate::tui::app::BackendRequest>,
}

impl ConnectionWorkbenchDriver {
    fn new(connection: Connection) -> Self {
        let last_label = connection.label();
        let last_catalogs = connection_catalog_names(&connection);
        let last_snapshot = connection.catalog();
        Self {
            connection: Some(connection),
            last_label,
            last_catalogs,
            last_snapshot,
            active_local: None,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            done_rx: None,
            progress_rx: None,
            pending: std::collections::VecDeque::new(),
        }
    }
}

impl crate::tui::WorkbenchDriver for ConnectionWorkbenchDriver {
    fn label(&self) -> String {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_label.clone(), Connection::label)
    }

    fn catalogs(&self) -> Vec<String> {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_catalogs.clone(), connection_catalog_names)
    }

    fn catalog_snapshot(&self) -> repl::CatalogSnapshot {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_snapshot.clone(), Connection::catalog)
    }

    fn dispatch(&mut self, request: crate::tui::app::BackendRequest) {
        let Some(mut conn) = self.connection.take() else {
            self.pending.push_back(request);
            return;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        self.cancel_flag = cancel.clone();
        self.active_local = match &conn {
            Connection::Local { sql, .. } => Some(sql.clone()),
            Connection::Remote(_) => None,
        };
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (prog_tx, prog_rx) = std::sync::mpsc::channel();
        self.done_rx = Some(done_rx);
        self.progress_rx = Some(prog_rx);

        drop(spawn_blocking_in_context(move || {
            let event = match request {
                crate::tui::app::BackendRequest::Execute {
                    sql,
                    explain,
                    table_pattern,
                    plan_only,
                } => execute_workbench_sql(
                    &mut conn,
                    &sql,
                    explain,
                    table_pattern,
                    plan_only,
                    &cancel,
                    &prog_tx,
                ),
                crate::tui::app::BackendRequest::Connect { args } => {
                    match open_connection_cancellable(&args, &cancel) {
                        Ok(next) => {
                            conn = next;
                            let label = conn.label();
                            let catalogs = connection_catalog_names(&conn);
                            let snap = conn.catalog();
                            crate::tui::app::BackendEvent::Message {
                                text: format!("Connected to {label}"),
                                catalog: Some(snap),
                                connection_label: label,
                                catalogs,
                            }
                        }
                        Err(err) => crate::tui::app::BackendEvent::Error {
                            interrupted: err.is_interrupted(),
                            message: err.to_string(),
                        },
                    }
                }
                crate::tui::app::BackendRequest::RefreshCatalog => {
                    match &mut conn {
                        Connection::Local { sql, .. } => sql.invalidate_catalog(),
                        Connection::Remote(cache) => cache.reset(),
                    }
                    let snap = conn.catalog();
                    let label = conn.label();
                    let catalogs = connection_catalog_names(&conn);
                    crate::tui::app::BackendEvent::CatalogRefreshed {
                        snapshot: snap,
                        connection_label: label,
                        catalogs,
                    }
                }
            };
            let _ = done_tx.send((conn, event));
        }));
    }

    fn cancel(&mut self) {
        self.cancel_flag.store(true, Ordering::Release);
        if let Some(local) = &self.active_local {
            local.session.cancel();
        }
    }

    fn poll_events(&mut self) -> Vec<crate::tui::app::BackendEvent> {
        let mut events = Vec::new();
        if let Some(rx) = &self.progress_rx {
            while let Ok((snapshot, requested_workers)) = rx.try_recv() {
                events.push(crate::tui::app::BackendEvent::Progress {
                    snapshot,
                    requested_workers,
                });
            }
        }
        if let Some(rx) = &self.done_rx
            && let Ok((conn, ev)) = rx.try_recv()
        {
            self.last_label = conn.label();
            self.last_catalogs = connection_catalog_names(&conn);
            if let crate::tui::app::BackendEvent::QueryFinished {
                catalog: Some(ref s),
                ..
            }
            | crate::tui::app::BackendEvent::Message {
                catalog: Some(ref s),
                ..
            }
            | crate::tui::app::BackendEvent::CatalogRefreshed {
                snapshot: ref s, ..
            } = ev
            {
                self.last_snapshot = s.clone();
            }
            self.connection = Some(conn);
            self.active_local = None;
            self.done_rx = None;
            self.progress_rx = None;
            events.push(ev);
            if let Some(next) = self.pending.pop_front() {
                self.dispatch(next);
            }
        }
        events
    }

    fn poll_live_progress(&self) -> Option<(goose_dataframe::ExecutionProgressSnapshot, u64)> {
        self.active_local
            .as_ref()
            .map(|local| (local.session.progress(), 0))
    }
}

fn run_interactive_repl(
    connection: Connection,
    connection_label: &str,
    settings: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    let stdin = io::stdin();
    let tty = stdin.is_terminal() && io::stdout().is_terminal();
    let dumb_term = goose_ir::GlobalContext::current()
        .env_var("TERM")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("dumb"));
    if tty && !dumb_term {
        let mut driver = ConnectionWorkbenchDriver::new(connection);
        crate::tui::run(&mut driver, connection_label, settings)
    } else {
        let connection = std::cell::RefCell::new(connection);
        let mut interrupt = repl::Interrupt::new()?;
        repl::run(stdin.lock(), io::stdout(), settings, |text, mode, out| {
            connection
                .borrow_mut()
                .execute(text, mode, out, &mut interrupt)
        })
    }
}
