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
use std::path::Path;
use std::path::PathBuf;

use reqwest::Method;

use crate::cli::ConnectionArgs;
use crate::cli::JobArgs;
use crate::cli::JobCommand;
use crate::cli::OutputFormat;
use crate::cli::SqlOptions;
use crate::cli::TableJsonFormat;
use crate::client::JobRef;
use crate::client::Remote;
use crate::config::client::ClientSettings;
use crate::error::CliError;
use crate::job_ref::RecentJob;
use crate::job_ref::ResultCache;
use crate::repl::ReplSettings;

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: JobArgs,
) -> exn::Result<(), CliError> {
    let JobArgs {
        mut remote,
        coordinator_id,
        verbose,
        agent,
        no_agent,
        operation,
    } = args;
    let (reference, format, expanded, ascii) = match &operation {
        JobCommand::Ls { .. } => (None, None, false, false),
        JobCommand::Show { reference, .. }
        | JobCommand::Wait { reference }
        | JobCommand::Cancel { reference } => (Some(reference.as_str()), None, false, false),
        JobCommand::Result {
            reference,
            format,
            expanded,
            ascii,
            ..
        } => (Some(reference.as_str()), *format, *expanded, *ascii),
    };
    let job = match reference {
        Some(reference) => {
            let job = crate::job_ref::lookup(ctx, reference)?;
            select_job_target(&mut remote, reference, &job)?;
            Some(job)
        }
        None => None,
    };
    let coordinator = coordinator_id.or_else(|| job.as_ref()?.affinity().map(str::to_owned));
    let id = job.as_ref().map(|j| j.job_id.clone()).unwrap_or_default();
    let opts = SqlOptions {
        remote,
        format,
        expanded,
        ascii,
        agent,
        no_agent,
        ..Default::default()
    };
    let client = ClientSettings::resolve(ctx, &opts, false, false)?;
    let target = client.target(ctx)?.ok_or_else(|| {
        CliError::invalid_arg(
            "Job commands require a coordinator. Select --connect (-C) or configure [client].connect.",
        )
    })?;
    let remote = Remote::from_target(ctx, &target)?;
    let reference = JobRef {
        id: id.clone(),
        coordinator: coordinator.clone(),
    };
    let render_settings = |fmt: OutputFormat, is_tty: bool| {
        let mut settings = ReplSettings::new(&remote.ctx, fmt, false, false, false);
        settings.render.terminal = is_tty;
        settings.render.ascii = client.ascii;
        settings.render.expanded = client.expanded;
        settings.render.null_value = client.null_value.clone();
        settings.timer = client.timing;
        settings
    };
    let mut record = match operation {
        JobCommand::Ls { format } => {
            let mut record = remote.call(Method::GET, "/api/v1/jobs", None).await?;
            let json = job_wants_json(
                ctx,
                format,
                agent,
                no_agent,
                &opts.remote.files,
                io::stdout().is_terminal(),
            )?;
            if !json {
                return crate::output::stdout_line(format_args!(
                    "{}",
                    render_job_table(&record).trim_end()
                ));
            }
            if !verbose {
                compact_job_json(&mut record);
            }
            return crate::output::stdout_line(format_args!("{record}"));
        }
        JobCommand::Show { format, .. } => {
            let mut record = remote
                .call_on(
                    Method::GET,
                    &format!("/api/v1/jobs/{id}"),
                    None,
                    coordinator.as_deref(),
                )
                .await?;
            let json = job_wants_json(
                ctx,
                format,
                agent,
                no_agent,
                &opts.remote.files,
                io::stdout().is_terminal(),
            )?;
            if !json {
                return crate::output::stdout_line(format_args!(
                    "{}",
                    render_job_detail(&record, verbose).trim_end()
                ));
            }
            if !verbose {
                compact_job_json(&mut record);
            }
            return crate::output::stdout_line(format_args!("{record}"));
        }
        JobCommand::Wait { .. } => remote.wait(&reference, client.editor.color).await?,
        JobCommand::Cancel { .. } => {
            remote
                .call_on(
                    Method::DELETE,
                    &format!("/api/v1/jobs/{id}"),
                    None,
                    coordinator.as_deref(),
                )
                .await?
        }
        JobCommand::Result {
            limit,
            offset,
            output: Some(dest),
            format: explicit_format,
            ..
        } => {
            let page = page_bounds(offset, limit);
            return save_job_result(&remote, &reference, page, &dest, explicit_format, &client)
                .await;
        }
        JobCommand::Result {
            limit,
            offset,
            output: None,
            ..
        } => {
            let settings = render_settings(client.format, io::stdout().is_terminal());
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = if let Some((off, lim)) = page_bounds(offset, limit) {
                remote
                    .render_preview(&reference, off, lim, &settings, &mut out)
                    .await?
            } else {
                remote
                    .render_waited_job(&reference, None, &settings, &mut out)
                    .await?
            };
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
    };
    if !verbose {
        compact_job_json(&mut record);
    }
    crate::output::stdout_line(format_args!("{record}"))
}

/// Chooses JSON or a human table for `goose job ls` and `goose job show`: `--format`, then
/// `GOOSE_FORMAT`, then explicit `--agent` / `GOOSE_AGENT_MODE`, then `[client].format`, then a
/// table on a terminal and JSON when piped or under auto-detected coding-agent environments.
fn job_wants_json(
    ctx: &goose_ir::GlobalContext,
    explicit: Option<TableJsonFormat>,
    agent: bool,
    no_agent: bool,
    files: &crate::cli::ConfigFiles,
    stdout_is_tty: bool,
) -> exn::Result<bool, CliError> {
    if let Some(format) = explicit {
        return Ok(format == TableJsonFormat::Json);
    }
    if let Some(raw) = crate::config::non_empty_env_in(ctx, "GOOSE_FORMAT") {
        let format = OutputFormat::parse(&raw)?;
        return Ok(matches!(format, OutputFormat::Json | OutputFormat::Jsonl));
    }
    let (agent_enabled, source) =
        crate::cli::resolve_agent_mode(ctx, agent, no_agent, stdout_is_tty)?;
    if crate::cli::agent_mode_is_explicit(agent_enabled, &source) {
        return Ok(true);
    }
    if let Some(format) = crate::config::layers::Settings::load_in(ctx, files, false)?
        .file
        .client
        .format
    {
        return Ok(matches!(format, OutputFormat::Json | OutputFormat::Jsonl));
    }
    Ok(!stdout_is_tty || agent_enabled)
}

const JOB_TABLE_SQL_WIDTH: usize = 60;

/// Renders the `GET /api/v1/jobs` listing as an aligned plain-text table.
pub fn render_job_table(listing: &serde_json::Value) -> String {
    let jobs = listing["jobs"]
        .as_array()
        .or_else(|| listing.as_array())
        .map(Vec::as_slice)
        .unwrap_or_default();
    if jobs.is_empty() {
        return "No jobs.\n".to_owned();
    }
    let text = |value: &serde_json::Value| match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Null => "-".to_owned(),
        other => other.to_string(),
    };
    let headers = ["JOB_ID", "STATE", "WALL", "ROWS", "SCANNED", "SQL"];
    let rows: Vec<[String; 6]> = jobs
        .iter()
        .map(|job| {
            let sql = job["sql"]
                .as_str()
                .unwrap_or_default()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            let sql = if sql.chars().count() > JOB_TABLE_SQL_WIDTH {
                let mut clipped: String = sql.chars().take(JOB_TABLE_SQL_WIDTH - 1).collect();
                clipped.push('…');
                clipped
            } else {
                sql
            };
            [
                text(&job["job_id"]),
                text(&job["state"]),
                job["wall_ms"]
                    .as_f64()
                    .map_or_else(|| "-".to_owned(), |ms| format!("{ms:.1}ms")),
                text(&job["total_rows"]),
                job["bytes_scanned"]
                    .as_u64()
                    .map_or_else(|| "-".to_owned(), crate::output::bytes),
                sql,
            ]
        })
        .collect();
    let mut widths = headers.map(|h| h.chars().count());
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    let mut line = |cells: [&str; 6]| {
        let mut parts = Vec::with_capacity(6);
        for (i, cell) in cells.iter().enumerate() {
            let pad = widths[i].saturating_sub(cell.chars().count());
            parts.push(match i {
                2..=4 => format!("{}{cell}", " ".repeat(pad)),
                5 => (*cell).to_owned(),
                _ => format!("{cell}{}", " ".repeat(pad)),
            });
        }
        out.push_str(parts.join("  ").trim_end());
        out.push('\n');
    };
    line(headers);
    for row in &rows {
        line(row.each_ref().map(String::as_str));
    }
    if listing["truncated"].as_bool() == Some(true) {
        out.push_str(&format!(
            "({} of {} jobs shown)\n",
            rows.len(),
            text(&listing["total_count"])
        ));
    }
    out
}

fn sum_profile_io_json(node: &serde_json::Value) -> Option<u64> {
    if !node.is_object() {
        return None;
    }
    let own = node["metrics"]["bytes_scanned"].as_u64().unwrap_or(0);
    let children: u64 = node["children"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(sum_profile_io_json)
        .sum();
    Some(own.saturating_add(children)).filter(|&n| n > 0)
}

/// Renders a single `GET /api/v1/jobs/<id>` `JobRecord` as a human key-value summary table.
pub fn render_job_detail(record: &serde_json::Value, verbose: bool) -> String {
    let text_or_dash = |value: &serde_json::Value| match value {
        serde_json::Value::String(s) if !s.is_empty() => s.clone(),
        serde_json::Value::Null | serde_json::Value::String(_) => "-".to_owned(),
        other => other.to_string(),
    };
    let write_origin = match &record["write_origin"] {
        serde_json::Value::String(s) if !s.is_empty() => s.clone(),
        serde_json::Value::Object(map) => map
            .get("managed")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .map_or_else(|| "-".to_owned(), |owner| format!("managed:{owner}")),
        _ => "-".to_owned(),
    };
    let routing_base = record["routing_mode"].as_str().filter(|s| !s.is_empty());
    let stage_mode = record["stage_execution_mode"]
        .as_str()
        .filter(|s| !s.is_empty());
    let routing = match (routing_base, stage_mode) {
        (Some(route), Some(mode)) => format!("{route} ({mode})"),
        (Some(route), None) => route.to_owned(),
        (None, Some(mode)) => mode.to_owned(),
        (None, None) => "-".to_owned(),
    };
    let wall = record["wall_ms"]
        .as_f64()
        .map_or_else(|| "-".to_owned(), |ms| format!("{ms:.1}ms"));
    let rows = record["total_rows"]
        .as_u64()
        .map_or_else(|| "-".to_owned(), |n| n.to_string());
    let scanned = record["bytes_scanned"]
        .as_u64()
        .map_or_else(|| "-".to_owned(), crate::output::bytes);
    let io_bytes = record["progress"]["completed_scan_bytes"]
        .as_u64()
        .filter(|&n| n > 0)
        .or_else(|| sum_profile_io_json(&record["profile"]))
        .or_else(|| record["progress"]["completed_scan_bytes"].as_u64())
        .map_or_else(|| "-".to_owned(), crate::output::bytes);
    let sql = record["sql"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("-")
        .to_owned();

    let mut pairs: Vec<(&str, String)> = vec![
        ("job_id", text_or_dash(&record["job_id"])),
        ("state", text_or_dash(&record["state"])),
        ("owner", text_or_dash(&record["owner_subject"])),
        ("tenant", text_or_dash(&record["tenant_id"])),
        ("write_origin", write_origin),
        ("routing", routing),
        ("wall", wall),
        ("rows", rows),
        ("scanned", scanned),
        ("io_bytes", io_bytes),
        ("sql", sql),
    ];

    if let Some(err) = record["error"].as_str().filter(|s| !s.is_empty()) {
        let formatted = match record["error_code"].as_str().filter(|s| !s.is_empty()) {
            Some(code) => format!("[{code}] {err}"),
            None => err.to_owned(),
        };
        pairs.push(("error", formatted));
    }

    if verbose {
        let explain = record["explain_text"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                let mut sections = Vec::new();
                for (label, key) in [
                    ("Logical Plan", "logical_plan"),
                    ("Optimized Plan", "optimized_plan"),
                    ("Physical Plan", "physical_plan"),
                ] {
                    if let Some(plan) = record[key]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        sections.push(format!("{label}:\n{plan}"));
                    }
                }
                (!sections.is_empty()).then(|| sections.join("\n"))
            });
        if let Some(explain) = explain {
            pairs.push(("explain", explain));
        }
    }

    let key_width = pairs.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
    let indent = " ".repeat(key_width + 2);
    let mut out = String::new();
    for (key, val) in pairs {
        let mut lines = val.lines();
        let first = lines.next().unwrap_or("-");
        let pad = " ".repeat(key_width.saturating_sub(key.len()) + 2);
        out.push_str(key);
        out.push_str(&pad);
        out.push_str(first.trim_end());
        out.push('\n');
        for cont in lines {
            if cont.trim().is_empty() {
                out.push('\n');
            } else {
                out.push_str(&indent);
                out.push_str(cont.trim_end());
                out.push('\n');
            }
        }
    }
    out
}

fn page_bounds(offset: Option<usize>, limit: Option<usize>) -> Option<(usize, usize)> {
    if offset.is_none() && limit.is_none() {
        return None;
    }
    Some((offset.unwrap_or(0), limit.unwrap_or(10)))
}

fn format_from_output_path(path: &Path) -> Option<OutputFormat> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("csv") => Some(OutputFormat::Csv),
        Some("tsv") => Some(OutputFormat::Tsv),
        Some("json") => Some(OutputFormat::Json),
        Some("jsonl" | "ndjson") => Some(OutputFormat::Jsonl),
        Some("md" | "markdown") => Some(OutputFormat::Markdown),
        _ => None,
    }
}

async fn save_job_result(
    remote: &Remote,
    reference: &JobRef,
    page: Option<(usize, usize)>,
    dest: &Path,
    explicit_format: Option<OutputFormat>,
    client: &ClientSettings,
) -> exn::Result<(), CliError> {
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| {
            CliError::invalid_arg(format!(
                "Cannot create parent directory '{}': {e}",
                parent.display()
            ))
        })?;
    }
    let ext = dest
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    if explicit_format.is_none() && matches!(ext.as_deref(), Some("goose" | "parquet" | "pq")) {
        let waited = remote.wait(reference, client.editor.color).await?;
        let (output, ..) = remote.decode_job_output(reference, page, waited).await?;
        let rows = output.total_rows;
        let tmp_dir = tempfile::Builder::new()
            .prefix("goose-job-save-")
            .tempdir()
            .map_err(crate::repl::output_error)?;
        crate::drilldown::save(&remote.ctx, tmp_dir.path(), &output)
            .map_err(crate::repl::output_error)?;
        let staged = tmp_dir.path().join(format!("{}.goose", output.query_id));
        if ext.as_deref() == Some("goose") {
            std::fs::copy(&staged, dest).map_err(CliError::from_output)?;
        } else {
            let db = goose_dataframe::Database::open(
                ":memory:",
                goose_dataframe::DatabaseOptions::default(),
            )
            .map_err(CliError::from_dataframe)?;
            let src = staged.to_string_lossy().replace('\'', "''");
            let dst = dest.to_string_lossy().replace('\'', "''");
            let sql = format!(
                "COPY (SELECT * FROM read_goose('{src}')) TO '{dst}' WITH (FORMAT PARQUET, OVERWRITE true)"
            );
            let mut stream = db.query(&sql, &[]).map_err(CliError::from_dataframe)?;
            while stream
                .next_batch()
                .map_err(CliError::from_dataframe)?
                .is_some()
            {}
        }
        return crate::output::stderr_line(format_args!("Wrote {rows} rows to {}", dest.display()));
    }

    let fmt = explicit_format
        .or_else(|| format_from_output_path(dest))
        .unwrap_or(client.format);
    let mut settings = ReplSettings::new(&remote.ctx, fmt, false, false, false);
    settings.render.terminal = false;
    settings.render.ascii = client.ascii;
    settings.render.expanded = client.expanded;
    settings.render.null_value = client.null_value.clone();
    settings.timer = client.timing;

    let file = std::fs::File::create(dest).map_err(|e| {
        CliError::invalid_arg(format!(
            "Cannot create output file '{}': {e}",
            dest.display()
        ))
    })?;
    let mut out = io::BufWriter::with_capacity(64 * 1024, file);
    let elapsed = if let Some((off, lim)) = page {
        remote
            .render_preview(reference, off, lim, &settings, &mut out)
            .await?
    } else {
        remote
            .render_waited_job(reference, None, &settings, &mut out)
            .await?
    };
    out.flush().map_err(CliError::from_output)?;
    crate::output::stderr_line(format_args!("Wrote result to {}", dest.display()))?;
    settings.report_time(elapsed)
}

/// Routes a job reference to its recorded connection or ad-hoc coordinator endpoint.
///
/// Named connections (`compute`) reject conflicting `--connect` flags so references like `sg:job_1`
/// or `@tag` bound to `[connection.sg]` are never silently rerouted, while ad-hoc endpoint URLs
/// recorded in `recent_jobs.jsonl` act as a default when `--connect` (`-C`) is omitted.
pub(crate) fn select_job_target(
    remote: &mut ConnectionArgs,
    raw_reference: &str,
    job: &RecentJob,
) -> exn::Result<(), CliError> {
    if let Some(compute) = job.compute.as_deref() {
        if remote
            .connect
            .as_deref()
            .is_some_and(|selected| selected != compute)
        {
            exn::bail!(CliError::invalid_arg(format!(
                "The job reference belongs to connection '{compute}'. Omit --connect, or pass a bare job ID."
            )));
        }
        remote.connect = Some(compute.to_owned());
        return Ok(());
    }
    if remote.connect.is_none()
        && crate::job_ref::JobSpec::is_reference_syntax(raw_reference)
        && let Some(endpoint) = job
            .endpoint
            .as_deref()
            .and_then(crate::job_ref::sanitize_endpoint)
    {
        remote.connect = Some(endpoint);
    }
    Ok(())
}

/// Returns a cached copy of a retained result, downloading it within the cache budget on a miss.
pub(crate) async fn fetch_into_cache(
    remote: &Remote,
    job: &RecentJob,
    coordinator: Option<String>,
    cache: &ResultCache,
) -> exn::Result<(PathBuf, bool), CliError> {
    if let Some(path) = cache.get(job) {
        return Ok((path, true));
    }
    let reference = JobRef {
        id: job.job_id.clone(),
        coordinator,
    };
    let (record, schema, batches) = remote.download(&reference, cache.budget()).await?;
    let text = |key: &str| {
        record[key]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let scoped = RecentJob {
        state_id: text("state_id").or_else(|| job.state_id.clone()),
        coordinator_id: text("coordinator_id").or_else(|| job.coordinator_id.clone()),
        ..job.clone()
    };
    let scope = ResultCache::scope(&scoped).unwrap_or("default").to_owned();
    let path = cache.put(&scope, &job.job_id, &schema, &batches)?;
    Ok((path, false))
}

/// Resolves a reference to a cached local `.goose` file for local SQL.
/// A miss downloads the result when the reference names its connection.
pub(crate) async fn local_result_file(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    raw: &str,
    files: &crate::cli::ConfigFiles,
    cache: &ResultCache,
) -> exn::Result<PathBuf, CliError> {
    let job = crate::job_ref::lookup(ctx, raw)?;
    if let Some(path) = cache.get(&job) {
        return Ok(path);
    }
    let Some(compute) = job.compute.clone().or_else(|| {
        job.endpoint
            .as_deref()
            .and_then(crate::job_ref::sanitize_endpoint)
    }) else {
        exn::bail!(CliError::invalid_arg(format!(
            "Job result '{}' is not in the local cache. Run goose job result -o <path> or pass its connection first.",
            job.job_id
        )));
    };
    let remote_args = ConnectionArgs {
        files: crate::cli::ConfigFiles {
            config: files.config.clone(),
            no_config: files.no_config,
        },
        connect: Some(compute),
        ..Default::default()
    };
    let target = crate::config::client::resolve_coordinator_target_in(ctx, &remote_args)?
        .ok_or_else(|| CliError::invalid_arg("The job connection has no coordinator endpoint"))?;
    let remote = Remote::from_target(ctx, &target)?;
    let coordinator = job.affinity().map(str::to_owned);
    Ok(fetch_into_cache(&remote, &job, coordinator, cache).await?.0)
}

/// Replaces `job('<ref>')` table functions with reads of cached local result files.
pub(crate) async fn bind_job_functions(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    script: String,
    files: &crate::cli::ConfigFiles,
    cache: &ResultCache,
) -> exn::Result<String, CliError> {
    let calls = crate::job_ref::job_function_calls(&script);
    if calls.is_empty() {
        return Ok(script);
    }
    let mut out = String::with_capacity(script.len());
    let mut last = 0;
    for (range, raw) in calls {
        let path = local_result_file(ctx, &raw, files, cache).await?;
        let path = path
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("The job cache path is not valid UTF-8"))?;
        out.push_str(&script[last..range.start]);
        out.push_str(&format!("read_goose('{}')", path.replace('\'', "''")));
        last = range.end;
    }
    out.push_str(&script[last..]);
    Ok(out)
}

/// Replaces `job:<ref>` table URIs in a local workspace with cached result files.
pub(crate) async fn bind_job_tables(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    spec: &mut goose_io::workspace::WorkspaceSpec,
    files: &crate::cli::ConfigFiles,
    cache: &ResultCache,
) -> exn::Result<(), CliError> {
    use goose_io::workspace::OneOrMany;
    use goose_io::workspace::TableFormatSpec;
    for table in spec.tables.values_mut() {
        let uris: Vec<&mut String> = match &mut table.uri {
            OneOrMany::One(uri) => vec![uri],
            OneOrMany::Many(uris) => uris.iter_mut().collect(),
        };
        let mut bound = false;
        for uri in uris {
            if let Some(raw) = uri.strip_prefix(crate::job_ref::TABLE_URI_PREFIX) {
                let path = local_result_file(ctx, raw, files, cache).await?;
                *uri = path
                    .to_str()
                    .ok_or_else(|| CliError::invalid_arg("The job cache path is not valid UTF-8"))?
                    .to_owned();
                bound = true;
            }
        }
        if bound && table.format == TableFormatSpec::Auto {
            table.format = TableFormatSpec::Goose;
        }
    }
    Ok(())
}

fn strip_verbose_fields(obj: &mut serde_json::Map<String, serde_json::Value>) {
    obj.remove("logical_plan");
    obj.remove("optimized_plan");
    obj.remove("physical_plan");
    obj.remove("profile");
}

fn compact_job_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Array(jobs)) = map.get_mut("jobs") {
                for job in jobs {
                    if let serde_json::Value::Object(job_map) = job {
                        strip_verbose_fields(job_map);
                    }
                }
            } else {
                strip_verbose_fields(map);
            }
        }
        serde_json::Value::Array(jobs) => {
            for job in jobs {
                if let serde_json::Value::Object(job_map) = job {
                    strip_verbose_fields(job_map);
                }
            }
        }
        _ => {}
    }
}
