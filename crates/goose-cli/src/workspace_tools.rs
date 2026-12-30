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

use std::io::Write;
use std::io::{self};
use std::path::Path;
use std::path::PathBuf;

use clap::Args;
use clap::Subcommand;
use clap::ValueEnum;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceFormat;
use goose_io::workspace::WorkspaceSpec;
use goose_io::workspace::{self};
use serde_json::json;

use crate::error::CliError;

#[derive(Debug, Subcommand)]
pub enum Tools {
    /// Create a starter Goosefile without overwriting existing files
    Init {
        #[arg(default_value = "Goosefile.toml")]
        file: PathBuf,
    },
    /// Validate a workspace, print its resolved redacted spec (--show), or emit JSON Schema
    /// (--schema)
    Check {
        #[command(flatten)]
        inspect: Inspect,
        #[command(flatten)]
        files: crate::cli::ConfigFiles,
        /// Resolve credentials, bind tables and views, and check catalog read access
        #[arg(long)]
        online: bool,
        /// Print the resolved, redacted workspace with field source annotations
        #[arg(long)]
        show: bool,
        /// Print the Goosefile JSON Schema and exit
        #[arg(
            long,
            conflicts_with_all = ["file", "workspace", "profile", "online", "show"]
        )]
        schema: bool,
    },
    /// Compare two resolved workspaces
    Diff {
        old: PathBuf,
        new: PathBuf,
        #[arg(long)]
        profile: Option<String>,
    },
    /// Trigger a live configuration reload on a running coordinator
    Reload {
        /// Coordinator target: http(s)://URL, flock://<name>, or [connection.<name>] (env:
        /// GOOSE_CONNECT)
        #[arg(short = 'C', long = "connect", value_name = "TARGET")]
        connect: Option<String>,
        /// Bearer token for coordinator authentication (env: GOOSE_TOKEN)
        #[arg(
            long,
            value_name = "TOKEN",
            conflicts_with = "token_file",
            allow_hyphen_values = true
        )]
        token: Option<String>,
        /// Path to file containing bearer token (env: GOOSE_TOKEN_FILE)
        #[arg(long, value_name = "PATH", conflicts_with = "token")]
        token_file: Option<PathBuf>,
        /// Output format (text or json)
        #[arg(long, value_enum, default_value = "text")]
        format: ReloadFormat,
        /// Emit structured JSON output for automation and coding agents
        #[arg(long)]
        agent: bool,
        #[command(flatten)]
        files: crate::cli::ConfigFiles,
    },
}

#[derive(Debug, Args)]
pub struct Inspect {
    #[arg(conflicts_with = "workspace")]
    file: Option<PathBuf>,
    /// Goosefile path to inspect (equivalent to the positional FILE argument)
    #[arg(short = 'w', long, value_name = "FILE", conflicts_with = "file")]
    workspace: Option<PathBuf>,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long, value_enum, default_value = "trusted")]
    posture: Posture,
    /// Output format: text, json, or toml (toml implies --show)
    #[arg(long, value_enum, default_value = "text")]
    format: CheckFormat,
}

impl Inspect {
    fn explicit_file(&self) -> Option<&PathBuf> {
        self.workspace.as_ref().or(self.file.as_ref())
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Posture {
    Trusted,
    Remote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CheckFormat {
    Text,
    Json,
    Toml,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ReloadFormat {
    Text,
    Json,
}

fn online(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    spec: &mut WorkspaceSpec,
    files: &crate::cli::ConfigFiles,
    path: Option<&Path>,
    posture: TrustPosture,
) -> exn::Result<(), CliError> {
    spec.validate_all_auth(posture.clone())
        .map_err(crate::workspace::from_workspace_io)?;
    let mut remote_targets = std::collections::BTreeSet::new();
    for catalog in spec.catalogs.values() {
        if let Some((endpoint, auth)) = catalog.remote_target() {
            remote_targets.insert((endpoint.to_owned(), auth.map(str::to_owned)));
        }
    }
    let job_tables = spec.tables.values().any(|table| {
        table
            .uri
            .as_ref()
            .iter()
            .any(|uri| uri.starts_with(crate::job_ref::TABLE_URI_PREFIX))
    });
    let runtime = if job_tables || !remote_targets.is_empty() {
        if path.is_none() && !remote_targets.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Specify a Goosefile explicitly to check remote catalogs"
            ));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| CliError::internal(e.to_string()))?;
        if job_tables {
            let config = crate::config::layers::Settings::load_in(ctx, files, false)?.file;
            let scratch = crate::platform::resolve_scratch_dir(
                ctx,
                None,
                config.execution.scratch_dir.as_deref(),
            );
            let cache = crate::platform::resolve_cache_settings(
                ctx,
                &Default::default(),
                &config.execution,
                scratch.as_deref(),
            )?;
            let cache = crate::job_ref::ResultCache::new(ctx, &cache);
            runtime.block_on(crate::job::bind_job_tables(ctx, spec, files, &cache))?;
        }
        for (endpoint, auth) in &remote_targets {
            runtime.block_on(async {
                crate::client::Remote::from_workspace_route(
                    ctx,
                    endpoint,
                    auth.as_deref(),
                    spec,
                    &posture,
                )
                .await?
                .check_connection()
                .await
            })?;
        }
        Some(runtime)
    } else {
        None
    };
    let mut context = goose_session::SessionContext::new();
    context
        .apply_workspace(spec, posture.clone())
        .map_err(CliError::from_dataframe)?;
    for (name, catalog) in &spec.catalogs {
        if let Some((endpoint, auth)) = catalog.remote_target() {
            let rt = runtime
                .as_ref()
                .expect("runtime initialized when remote catalogs exist");
            let quoted = format!("\"{}\"", name.replace('"', "\"\""));
            let probe_sql = format!("SHOW TABLES FROM {quoted}");
            rt.block_on(async {
                crate::client::Remote::from_workspace_route(ctx, endpoint, auth, spec, &posture)
                    .await?
                    .check_sql(&probe_sql)
                    .await
            })?;
        } else {
            context.list_mounted_tables(name, None).map_err(|e| {
                CliError::invalid_arg(format!("Cannot read catalog {name}: {}", e.message))
            })?;
        }
    }
    if let Some(rt) = &runtime {
        for view in context.remote_views() {
            let body = view.sql.trim().trim_end_matches(';').trim();
            let probe_sql = format!("EXPLAIN {body}");
            rt.block_on(async {
                crate::client::Remote::from_workspace_route(
                    ctx,
                    &view.endpoint,
                    view.auth.as_deref(),
                    spec,
                    &posture,
                )
                .await?
                .check_sql(&probe_sql)
                .await
            })
            .map_err(|err| {
                if matches!(
                    err.code,
                    goose_ir::ErrorCode::AuthRequired
                        | goose_ir::ErrorCode::AccessDenied
                        | goose_ir::ErrorCode::Transport
                ) {
                    err
                } else {
                    let code = err.code;
                    let msg = format!("views.{}.sql: {}", view.name, err.message);
                    err.raise(CliError::new(code, msg))
                }
            })?;
        }
    }
    Ok(())
}

fn reload_remote(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    remote_args: crate::cli::ConnectionArgs,
    format: ReloadFormat,
    agent: bool,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<String, CliError> {
    let target =
        crate::config::client::resolve_admin_coordinator_target(ctx, &remote_args, console)?
            .ok_or_else(|| {
                CliError::invalid_arg(
                    "workspace reload requires a coordinator target. Pass --connect (-C) <TARGET> or configure [client].connect.",
                )
            })?;
    let remote = crate::client::Remote::from_target(ctx, &target)?;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| CliError::internal(e.to_string()))?;
    let payload = runtime.block_on(remote.call(
        reqwest::Method::POST,
        "/api/v1/cluster/reload",
        Some(&json!({})),
    ))?;

    if agent || matches!(format, ReloadFormat::Json) {
        return Ok(payload.to_string());
    }

    let mounts = payload["mounts"].as_u64().unwrap_or(0);
    let static_tokens = payload["static_tokens"].as_u64().unwrap_or(0);
    let cluster_tokens = payload["cluster_tokens"].as_u64().unwrap_or(0);
    let mut lines = vec![format!(
        "Reloaded coordinator configuration (mounts: {mounts}, static_tokens: {static_tokens}, cluster_tokens: {cluster_tokens})"
    )];
    let restart_fields: Vec<&str> = payload["restart_required_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    let warnings: Vec<&str> = payload["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    if !restart_fields.is_empty() {
        lines.push(format!(
            "Restart required for startup-only fields: {}",
            restart_fields.join(", ")
        ));
    }
    for warning in warnings {
        lines.push(format!("Warning: {warning}"));
    }
    Ok(lines.join("\n"))
}

/// Collapses `/./` segments that path resolution leaves in local catalog and table URIs.
fn normalize_dot_segments(uri: &str) -> String {
    let mut out = uri.to_owned();
    while out.contains("/./") {
        out = out.replace("/./", "/");
    }
    if let Some(stripped) = out.strip_suffix("/.") {
        out = stripped.to_owned();
    }
    out
}

fn tidy_resolved_uris(spec: &mut WorkspaceSpec) {
    use goose_io::workspace::CatalogSpec;
    use goose_io::workspace::OneOrMany;
    for catalog in spec.catalogs.values_mut() {
        if let CatalogSpec::Iceberg { uri, .. } | CatalogSpec::Directory { uri, .. } = catalog {
            *uri = normalize_dot_segments(uri);
        }
    }
    for table in spec.tables.values_mut() {
        match &mut table.uri {
            OneOrMany::One(uri) => *uri = normalize_dot_segments(uri),
            OneOrMany::Many(uris) => {
                for uri in uris {
                    *uri = normalize_dot_segments(uri);
                }
            }
        }
    }
}

/// Adds the valid choices to a Goosefile error about an unknown catalog `type`.
fn explain_workspace_error(message: &str) -> String {
    let catalog_type = message.contains("catalogs.")
        && message.contains(".type")
        && message.contains("invalid field type or variant");
    if !catalog_type {
        return message.to_owned();
    }
    format!(
        "{message}\n  hint: valid catalog `type` values are \"cas\", \"iceberg\", \"iceberg_rest\", \"directory\", \"sample\" and \"remote\"; omit `type` to mount a local directory"
    )
}

fn execute(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: &Tools,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<String, CliError> {
    match args {
        Tools::Reload {
            connect,
            token,
            token_file,
            format,
            agent,
            files,
        } => reload_remote(
            ctx,
            crate::cli::ConnectionArgs {
                files: crate::cli::ConfigFiles {
                    config: files.config.clone(),
                    no_config: files.no_config,
                },
                connect: connect.clone(),
                token: token.clone(),
                token_file: token_file.clone(),
            },
            *format,
            *agent,
            console,
        ),
        Tools::Init { file } => {
            crate::workspace::init(ctx, file)?;
            Ok(format!("Created {}", file.display()))
        }
        Tools::Diff { old, new, profile } => {
            let resolved_profile = crate::workspace::profile(ctx, profile.as_deref());
            let read = |path: &PathBuf| {
                workspace::load_from_path(
                    path,
                    resolved_profile.as_deref(),
                    TrustPosture::TrustedHost,
                )
                .map_err(crate::workspace::from_workspace_io)
            };
            Ok(workspace::diff(&read(old)?.spec, &read(new)?.spec).to_string())
        }
        Tools::Check {
            inspect: opts,
            files,
            online: probe,
            show,
            schema,
        } => {
            if *schema {
                return serde_json::to_string_pretty(&workspace::json_schema())
                    .map_err(|_| CliError::internal("Cannot render schema").into());
            }
            let explicit_arg = opts
                .explicit_file()
                .map(|p| p.to_string_lossy().into_owned());
            let (Some(loc), is_explicit) = crate::config::client::resolve_workspace_only(
                ctx,
                files,
                explicit_arg,
                crate::workspace::Fallback::Discovered,
            )?
            else {
                exn::bail!(CliError::invalid_arg("No Goosefile found"));
            };
            if goose_io::is_remote_uri(&loc) {
                exn::bail!(CliError::invalid_arg(
                    "workspace check requires a local Goosefile path, not a remote URI"
                ));
            }
            let path = goose_io::local_path_from_location(&loc).map_err(CliError::from_io)?;
            let explicit_path = is_explicit.then_some(path.as_path());
            let posture = match opts.posture {
                Posture::Trusted => TrustPosture::TrustedHost,
                Posture::Remote => TrustPosture::RemoteUntrusted,
            };
            let resolved_profile = crate::workspace::profile(ctx, opts.profile.as_deref());
            let profile = resolved_profile.as_deref();
            let show_spec = *show || matches!(opts.format, CheckFormat::Toml);

            if show_spec {
                let (mut loaded, mut sources) =
                    workspace::load_with_sources(&path, profile, posture.clone())
                        .map_err(crate::workspace::from_workspace_io)?;
                if *probe {
                    online(ctx, &mut loaded.spec, files, explicit_path, posture)?;
                }
                let mut spec = loaded.spec.redacted();
                tidy_resolved_uris(&mut spec);
                for value in sources.values_mut() {
                    *value = normalize_dot_segments(value);
                }
                return match opts.format {
                    CheckFormat::Json => {
                        let mut result = json!(spec);
                        result["sources"] = json!(sources);
                        Ok(result.to_string())
                    }
                    CheckFormat::Text | CheckFormat::Toml => {
                        let mut text = workspace::to_string(&spec, WorkspaceFormat::Toml)
                            .map_err(crate::workspace::from_workspace_io)?;
                        text.push_str("\n# Field sources\n");
                        for (key, source) in sources {
                            text.push_str(&format!("# {key:?} <- {source:?}\n"));
                        }
                        Ok(text)
                    }
                };
            }

            let mut spec = workspace::load_from_path(&path, profile, posture.clone())
                .map_err(crate::workspace::from_workspace_io)?
                .spec;
            let requires_trust = !spec.auth.is_empty()
                || spec
                    .catalogs
                    .values()
                    .any(|catalog| !catalog.is_read_only())
                || spec.tables.values().any(|table| !table.read_only);
            if *probe {
                online(ctx, &mut spec, files, explicit_path, posture)?;
            }
            let note = (!is_explicit && requires_trust).then(|| {
                format!(
                    "Auto-discovery treats projects as untrusted and read-only. After review, use -w {} to allow writes or authentication.",
                    path.strip_prefix(".").unwrap_or(&path).display()
                )
            });
            Ok(match opts.format {
                CheckFormat::Text => {
                    let mut text = format!("{}: OK", path.display());
                    if let Some(note) = note {
                        text.push('\n');
                        text.push_str(&note);
                    }
                    text
                }
                CheckFormat::Json => json!({
                    "file": path, "valid": true, "online": probe, "diagnostics": [],
                    "note": note
                })
                .to_string(),
                CheckFormat::Toml => unreachable!("handled above"),
            })
        }
    }
}

pub(crate) fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: &Tools,
    json_errors: bool,
    console: crate::execution_log::ConsoleLog,
) -> i32 {
    let (output, status) = match execute(ctx, args, console) {
        Ok(text) => (text, 0),
        Err(e) => {
            if let Tools::Check { inspect: opts, .. } = args
                && matches!(opts.format, CheckFormat::Json)
            {
                (
                    json!({"file": opts.explicit_file(), "valid": false, "diagnostics": [{"message": explain_workspace_error(&e.message)}]})
                        .to_string(),
                    1,
                )
            } else if let Tools::Reload { format, agent, .. } = args
                && (*agent || matches!(format, ReloadFormat::Json))
            {
                (
                    json!({
                        "reloaded": false,
                        "error": {
                            "code": e.code.as_str(),
                            "message": e.message,
                        }
                    })
                    .to_string(),
                    1,
                )
            } else {
                let mut err = (*e).clone();
                err.message = explain_workspace_error(&err.message);
                let formatted = if json_errors {
                    crate::diagnostic::format_agent_error(&err)
                } else {
                    crate::diagnostic::format_human_error(&err)
                };
                let _ = writeln!(io::stderr().lock(), "{formatted}");
                return 1;
            }
        }
    };
    match writeln!(io::stdout().lock(), "{}", output.trim_end()) {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => 2,
        _ => status,
    }
}
