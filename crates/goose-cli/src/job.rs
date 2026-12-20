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

use std::collections::BTreeMap;
use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::path::PathBuf;

use reqwest::Method;

use crate::cli::ConnectionArgs;
use crate::cli::JobArgs;
use crate::cli::JobCommand;
use crate::cli::SqlOptions;
use crate::client::JobRef;
use crate::client::Remote;
use crate::config::client::ClientSettings;
use crate::error::CliError;
use crate::job_ref::RecentJob;
use crate::job_ref::ResultCache;
use crate::repl::ReplSettings;

pub(crate) async fn run(args: JobArgs) -> exn::Result<(), CliError> {
    let JobArgs {
        mut remote,
        coordinator_id,
        verbose,
        tag,
        operation,
    } = args;
    let (reference, sql_override, format) = match &operation {
        JobCommand::Ls => (None, None, None),
        JobCommand::Show { reference }
        | JobCommand::Wait { reference }
        | JobCommand::Cancel { reference }
        | JobCommand::Fetch { reference, .. } => (Some(reference.as_deref()), None, None),
        JobCommand::Result { reference, format }
        | JobCommand::Preview {
            reference, format, ..
        } => (Some(reference.as_deref()), None, *format),
        JobCommand::Sql {
            first,
            second,
            format,
            ..
        } => match second {
            Some(sql) => {
                crate::cli::parse_job_reference(first).map_err(CliError::invalid_arg)?;
                (Some(Some(first.as_str())), Some(sql.clone()), *format)
            }
            None if tag.is_some() => (Some(None), Some(first.clone()), *format),
            None => exn::bail!(CliError::invalid_arg(
                "Expected <REF> <SQL>, or pass --tag <NAME> <SQL>"
            )),
        },
    };
    let job = match reference {
        Some(reference) => {
            let job = resolve_reference(reference, tag.as_deref())?;
            select_compute(&mut remote, job.compute.as_deref())?;
            Some(job)
        }
        None if tag.is_some() => exn::bail!(CliError::invalid_arg(
            "--tag selects one job and cannot be used with this command"
        )),
        None => None,
    };
    let coordinator = coordinator_id.or_else(|| job.as_ref()?.affinity().map(str::to_owned));
    let id = job.as_ref().map(|j| j.job_id.clone()).unwrap_or_default();
    let mut opts = SqlOptions {
        remote,
        format,
        ..Default::default()
    };
    let mut operation = operation;
    if let JobCommand::Fetch { cache, .. } = &mut operation {
        opts.cache = std::mem::take(cache);
    }
    let client = ClientSettings::resolve(&opts, false, false)?;
    let target = client.target()?.ok_or_else(|| {
        CliError::invalid_arg(
            "Job commands require a coordinator. Select --endpoint or --connection.",
        )
    })?;
    let remote = Remote::from_target(&target)?;
    let reference = JobRef {
        id: id.clone(),
        coordinator: coordinator.clone(),
    };
    let render_settings = || {
        let mut settings = ReplSettings::new(client.format, false, false, false);
        settings.render.terminal = io::stdout().is_terminal();
        settings.timer = client.timing;
        settings
    };
    let mut record = match operation {
        JobCommand::Ls => remote.call(Method::GET, "/api/v1/jobs", None).await?,
        JobCommand::Show { .. } => {
            remote
                .call_on(
                    Method::GET,
                    &format!("/api/v1/jobs/{id}"),
                    None,
                    coordinator.as_deref(),
                )
                .await?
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
        JobCommand::Result { .. } => {
            let settings = render_settings();
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .render_waited_job(&reference, None, &settings, &mut out)
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
        JobCommand::Preview { limit, offset, .. } => {
            let settings = render_settings();
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .render_preview(&reference, offset, limit, &settings, &mut out)
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
        JobCommand::Sql { alias, .. } => {
            let sql = sql_override.expect("validated SQL argument for job sql");
            if !crate::drilldown::identifier(&alias) {
                exn::bail!(CliError::invalid_arg(
                    "Expected an SQL identifier for --alias"
                ));
            }
            let inputs = BTreeMap::from([(alias.to_ascii_lowercase(), id.clone())]);
            let settings = render_settings();
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .query_timed_with_inputs(
                    &sql,
                    &inputs,
                    coordinator.as_deref(),
                    &settings,
                    &mut out,
                    None,
                )
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
        JobCommand::Fetch { .. } => {
            let job = job.unwrap_or_default();
            let cache = ResultCache::new(&client.cache);
            let (path, cached) = fetch_into_cache(&remote, &job, coordinator, &cache).await?;
            serde_json::json!({
                "job_id": job.job_id,
                "ref": job.reference(),
                "path": path,
                "cached": cached,
            })
        }
    };
    if !verbose {
        compact_job_json(&mut record);
    }
    crate::output::stdout_line(format_args!("{record}"))
}

/// Resolves the positional reference or `--tag`; exactly one must be present.
pub(crate) fn resolve_reference(
    reference: Option<&str>,
    tag: Option<&str>,
) -> exn::Result<RecentJob, CliError> {
    match (reference, tag) {
        (Some(_), Some(_)) => exn::bail!(CliError::invalid_arg(
            "Pass either a job reference or --tag, not both"
        )),
        (Some(reference), None) => crate::job_ref::lookup(reference),
        (None, Some(tag)) => {
            crate::job_ref::lookup(&format!("@{}", crate::job_ref::tag_name(tag)?))
        }
        (None, None) => exn::bail!(CliError::invalid_arg(
            "Expected a job reference (job ID, <connection>:<job_id>, @last or @<tag>) or --tag"
        )),
    }
}

/// Routes a reference to the connection that accepted it unless the caller chose another.
pub(crate) fn select_compute(
    remote: &mut ConnectionArgs,
    compute: Option<&str>,
) -> exn::Result<(), CliError> {
    let Some(compute) = compute else {
        return Ok(());
    };
    if remote.endpoint.is_some()
        || remote
            .connection
            .as_deref()
            .is_some_and(|selected| selected != compute)
    {
        exn::bail!(CliError::invalid_arg(format!(
            "The job reference belongs to connection '{compute}'. Omit --endpoint and --connection, or pass a bare job ID."
        )));
    }
    remote.connection = Some(compute.to_owned());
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
    raw: &str,
    files: &crate::cli::ConfigFiles,
    cache: &ResultCache,
) -> exn::Result<PathBuf, CliError> {
    let job = crate::job_ref::lookup(raw)?;
    if let Some(path) = cache.get(&job) {
        return Ok(path);
    }
    let Some(compute) = job.compute.clone() else {
        exn::bail!(CliError::invalid_arg(format!(
            "Job result '{}' is not in the local cache. Run goose job fetch with its connection first.",
            job.job_id
        )));
    };
    let opts = SqlOptions {
        remote: ConnectionArgs {
            files: crate::cli::ConfigFiles {
                config: files.config.clone(),
                no_config: files.no_config,
            },
            connection: Some(compute),
            ..Default::default()
        },
        ..Default::default()
    };
    let client = ClientSettings::resolve(&opts, false, true)?;
    let target = client
        .target()?
        .ok_or_else(|| CliError::invalid_arg("The job connection has no coordinator endpoint"))?;
    let remote = Remote::from_target(&target)?;
    let coordinator = job.affinity().map(str::to_owned);
    Ok(fetch_into_cache(&remote, &job, coordinator, cache).await?.0)
}

/// Replaces `job('<ref>')` table functions with reads of cached local result files.
pub(crate) async fn bind_job_functions(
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
        let path = local_result_file(&raw, files, cache).await?;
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
                let path = local_result_file(raw, files, cache).await?;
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
