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
    /// Validate a workspace offline or probe its data sources
    Check {
        #[command(flatten)]
        inspect: Inspect,
        #[command(flatten)]
        files: crate::cli::ConfigFiles,
        /// Resolve credentials, bind tables and views, and check catalog read access
        #[arg(long)]
        online: bool,
    },
    /// Export the resolved workspace and optional session declarations
    Save {
        #[arg(default_value = "Goosefile.toml")]
        path: PathBuf,
        /// Source Goosefile (defaults to local discovery)
        #[arg(short = 'w', long)]
        workspace: Option<PathBuf>,
        #[arg(long)]
        profile: Option<String>,
        /// Apply session declarations before saving, without running queries
        #[arg(short, long)]
        command: Vec<String>,
    },
    /// Print a redacted workspace
    Plan(Inspect),
    /// Compare two resolved workspaces
    Diff {
        old: PathBuf,
        new: PathBuf,
        #[arg(long)]
        profile: Option<String>,
    },
    /// Print the JSON schema
    Schema,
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
    #[arg(long, value_enum, default_value = "text")]
    format: Format,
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
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Json,
}

fn online(
    spec: &mut WorkspaceSpec,
    files: &crate::cli::ConfigFiles,
    path: Option<&Path>,
    posture: TrustPosture,
) -> exn::Result<(), CliError> {
    spec.validate_all_auth(posture.clone())
        .map_err(CliError::from_io)?;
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
            let config = crate::config::layers::Settings::load(files, false)?.file;
            let scratch =
                crate::platform::resolve_scratch_dir(None, config.client.scratch_dir.as_deref());
            let cache = crate::platform::resolve_cache_settings(
                &Default::default(),
                &config.cache,
                scratch.as_deref(),
            )?;
            let cache = crate::job_ref::ResultCache::new(&cache);
            runtime.block_on(crate::job::bind_job_tables(spec, files, &cache))?;
        }
        for (endpoint, auth) in &remote_targets {
            runtime.block_on(async {
                crate::client::Remote::from_workspace_route(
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
    let mut context = goose_dataframe::SessionContext::new();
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
                crate::client::Remote::from_workspace_route(endpoint, auth, spec, &posture)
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

fn export(
    path: &Path,
    source: Option<&Path>,
    profile: Option<&str>,
    commands: &[String],
) -> exn::Result<String, CliError> {
    let source = match source {
        Some(file) => Some(file.to_owned()),
        None => workspace::discover_in_dir(".").map_err(CliError::from_io)?,
    };
    let baseline = match source {
        Some(file) => {
            workspace::load_from_path(file, profile, TrustPosture::TrustedHost)
                .map_err(CliError::from_io)?
                .spec
        }
        None if profile.is_some() => {
            exn::bail!(CliError::invalid_arg(
                "A profile requires a Goosefile; pass -w <file> or run in a directory containing one"
            ))
        }
        None => WorkspaceSpec::default(),
    };
    let mut spec = baseline.clone();
    let mut layers = crate::workspace::SessionSettings {
        baseline: baseline.defaults.clone(),
        ..Default::default()
    };
    for command in commands {
        for range in goose_control::split_sql_statement_ranges(command) {
            let text = command[range].trim();
            let mut proposed = None;
            if !text.starts_with('.') {
                crate::workspace::edit(
                    text,
                    &spec,
                    &baseline,
                    &mut layers,
                    TrustPosture::TrustedHost,
                    &mut io::sink(),
                    |next| {
                        proposed = Some(next);
                        Ok(())
                    },
                )?;
            }
            spec = proposed.ok_or_else(|| {
                CliError::invalid_arg("Expected a session declaration for workspace save")
            })?;
        }
    }
    crate::workspace::save(path, &spec)?;
    Ok(format!("Saved {}", path.display()))
}

fn execute(args: &Tools) -> exn::Result<String, CliError> {
    match args {
        Tools::Init { file } => {
            crate::workspace::init(file)?;
            Ok(format!("Created {}", file.display()))
        }
        Tools::Save {
            path,
            workspace,
            profile,
            command,
        } => export(path, workspace.as_deref(), profile.as_deref(), command),
        Tools::Schema => serde_json::to_string_pretty(&workspace::json_schema())
            .map_err(|_| CliError::internal("Cannot render schema").into()),
        Tools::Diff { old, new, profile } => {
            let read = |path: &PathBuf| {
                workspace::load_from_path(path, profile.as_deref(), TrustPosture::TrustedHost)
                    .map_err(CliError::from_io)
            };
            Ok(workspace::diff(&read(old)?.spec, &read(new)?.spec).to_string())
        }
        Tools::Plan(opts) | Tools::Check { inspect: opts, .. } => {
            let explicit = opts.explicit_file();
            let path = match explicit {
                Some(p) => p.clone(),
                None => workspace::discover_in_dir(".")
                    .map_err(CliError::from_io)?
                    .ok_or_else(|| CliError::invalid_arg("No Goosefile found"))?,
            };
            let posture = match opts.posture {
                Posture::Trusted => TrustPosture::TrustedHost,
                Posture::Remote => TrustPosture::RemoteUntrusted,
            };
            let profile = opts.profile.as_deref();
            if let Tools::Check {
                online: probe,
                files,
                ..
            } = args
            {
                let mut spec = workspace::load_from_path(&path, profile, posture.clone())
                    .map_err(CliError::from_io)?
                    .spec;
                let requires_trust = !spec.auth.is_empty()
                    || spec
                        .catalogs
                        .values()
                        .any(|catalog| !catalog.is_read_only())
                    || spec.tables.values().any(|table| !table.read_only);
                if *probe {
                    online(&mut spec, files, explicit.map(PathBuf::as_path), posture)?;
                }
                let note = requires_trust.then(|| {
                    format!(
                        "Auto-discovery treats projects as untrusted and read-only. After review, use -w {} to allow writes or authentication.",
                        path.strip_prefix(".").unwrap_or(&path).display()
                    )
                });
                return Ok(match opts.format {
                    Format::Text => {
                        let mut text = format!("{}: OK", path.display());
                        if let Some(note) = note {
                            text.push('\n');
                            text.push_str(&note);
                        }
                        text
                    }
                    Format::Json => json!({
                        "file":path, "valid":true, "online":probe, "diagnostics":[],
                        "note":note
                    })
                    .to_string(),
                });
            }
            let (loaded, sources) =
                workspace::load_with_sources(&path, profile, posture).map_err(CliError::from_io)?;
            let spec = loaded.spec.redacted();
            match opts.format {
                Format::Json => {
                    let mut result = json!(spec);
                    result["sources"] = json!(sources);
                    Ok(result.to_string())
                }
                Format::Text => {
                    let mut text = workspace::to_string(&spec, WorkspaceFormat::Toml)
                        .map_err(CliError::from_io)?;
                    text.push_str("\n# Field sources\n");
                    for (key, source) in sources {
                        text.push_str(&format!("# {key:?} <- {source:?}\n"));
                    }
                    Ok(text)
                }
            }
        }
    }
}

pub fn run(args: &Tools) -> i32 {
    let (output, status) = match execute(args) {
        Ok(text) => (text, 0),
        Err(e) => {
            if let Tools::Check { inspect: opts, .. } | Tools::Plan(opts) = args
                && matches!(opts.format, Format::Json)
            {
                (
                    json!({"file":opts.explicit_file(),"valid":false,"diagnostics":[{"message":e.message}]})
                        .to_string(),
                    1,
                )
            } else {
                let _ = writeln!(io::stderr().lock(), "{}", e.message);
                return 1;
            }
        }
    };
    match writeln!(io::stdout().lock(), "{}", output.trim_end()) {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => 2,
        _ => status,
    }
}
