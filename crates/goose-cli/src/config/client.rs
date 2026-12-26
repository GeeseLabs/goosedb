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
use std::path::PathBuf;

use super::CoordinatorTarget;
use super::layers::Layer;
use super::layers::Settings;
use super::non_empty_env;
use crate::cli::OutputFormat;
use crate::cli::SqlOptions;
use crate::error::CliError;
use crate::platform;

#[derive(Clone)]
struct Value<T> {
    value: T,
    source: String,
}

impl<T> Value<T> {
    fn new(value: T, source: &str) -> Self {
        Self {
            value,
            source: source.to_owned(),
        }
    }
}

enum Credential {
    Inline(String),
    File(PathBuf),
}

pub struct ClientSettings {
    pub workspace_explicit: bool,
    pub catalog: Option<String>,
    pub workspace: Option<String>,
    pub format: OutputFormat,
    pub no_header: bool,
    pub agent_mode: bool,
    pub agent_table: bool,
    pub max_rows: Option<usize>,
    pub threads: usize,
    pub memory_limit: Option<usize>,
    pub scratch: Option<PathBuf>,
    pub cache: goose_io::CacheSettings,
    pub connection_label: String,
    /// Named connection or Flock target selected for remote execution, if any.
    pub connection: Option<String>,
    pub editor: crate::repl::EditorSettings,
    pub expanded: crate::config::ExpandedMode,
    pub show_types: bool,
    pub max_col_width: Option<usize>,
    pub float_digits: Option<usize>,
    pub timing: bool,
    endpoint: Option<String>,
    credential: Option<Credential>,
    rows: Vec<(&'static str, String, String)>,
}

fn is_http_target(target: &str) -> bool {
    target.starts_with("http://") || target.starts_with("https://")
}

/// Resolve a remote `--connect` / `.connect` target (`http(s)://...`, `flock://<name>`, or
/// `[connection.<name>]`) into a `CoordinatorTarget`.
pub(crate) fn resolve_remote_target(
    target: &str,
    explicit_token: Option<String>,
    files: &crate::cli::ConfigFiles,
) -> exn::Result<Option<crate::config::CoordinatorTarget>, CliError> {
    if is_http_target(target) {
        return Ok(Some(crate::config::CoordinatorTarget {
            endpoint: target.to_owned(),
            token: explicit_token,
        }));
    }
    if let Some(flock_name) = target.strip_prefix("flock://") {
        let Some((endpoint, token_file)) = crate::flock::lookup_live(flock_name) else {
            exn::bail!(crate::flock::not_running(flock_name));
        };
        let token = match explicit_token {
            Some(t) => Some(t),
            None => Some(super::read_token(&token_file)?),
        };
        return Ok(Some(crate::config::CoordinatorTarget { endpoint, token }));
    }
    let settings = Settings::load(files, false)?;
    if let Some(conn) = settings.file.connection.get(target) {
        let token = match explicit_token {
            Some(t) => Some(t),
            None => conn
                .token_file
                .as_deref()
                .map(super::read_token)
                .transpose()?,
        };
        return Ok(Some(crate::config::CoordinatorTarget {
            endpoint: conn.endpoint.clone(),
            token,
        }));
    }
    Ok(None)
}

struct ResolvedConnection {
    connect_target: Option<Value<String>>,
    endpoint: Option<Value<String>>,
    named: Option<Value<String>>,
    credential: Option<Value<Credential>>,
}

impl ResolvedConnection {
    fn into_target(self) -> exn::Result<Option<CoordinatorTarget>, CliError> {
        let Some(endpoint) = self.endpoint else {
            return Ok(None);
        };
        let token = match self.credential.map(|v| v.value) {
            Some(Credential::Inline(token)) => Some(token),
            Some(Credential::File(path)) => Some(super::read_token(&path)?),
            None => None,
        };
        Ok(Some(CoordinatorTarget {
            endpoint: endpoint.value.trim_end_matches('/').to_owned(),
            token,
        }))
    }
}

fn resolve_connection_state(
    settings: &Settings,
    remote: &crate::cli::ConnectionArgs,
    has_local_catalog: bool,
    quiet: bool,
) -> exn::Result<ResolvedConnection, CliError> {
    let file = &settings.file;
    let configured = |section, key| settings.source(section, key).map_or("default", Layer::name);
    let env_connect = non_empty_env("GOOSE_CONNECT");
    // Choose local catalog or remote target (`http(s)://...`, `flock://<name>`, or
    // `[connection.<name>]`) at each precedence level.
    let connect_target = if let Some(target) = &remote.connect {
        Some(Value::new(target.clone(), "command line"))
    } else if has_local_catalog {
        None
    } else if let Some(target) = &env_connect {
        Some(Value::new(target.clone(), "environment"))
    } else {
        file.client
            .connect
            .as_ref()
            .map(|target| Value::new(target.clone(), configured("client", "connect")))
    };
    let mut endpoint: Option<Value<String>> = None;
    let mut named: Option<Value<String>> = None;
    let mut selected_token = None;
    if let Some(target) = &connect_target {
        if is_http_target(&target.value) {
            endpoint = Some(target.clone());
        } else if let Some(flock_name) = target.value.strip_prefix("flock://") {
            if target.source == "project" {
                exn::bail!(CliError::invalid_arg(
                    "Select a local Flock with --connect, GOOSE_CONNECT or a trusted default"
                ));
            }
            let Some((flock_endpoint, token_file)) = crate::flock::lookup_live(flock_name) else {
                exn::bail!(crate::flock::not_running(flock_name));
            };
            named = Some(target.clone());
            endpoint = Some(Value::new(flock_endpoint, "local flock"));
            selected_token = Some(Value::new(Credential::File(token_file), "local flock"));
        } else if let Some(conn) = file.connection.get(&target.value) {
            if target.source == "project" && conn.token_file.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "Select the authenticated connection with --connect, GOOSE_CONNECT or a trusted default"
                ));
            }
            let origin = configured("connection", &target.value);
            named = Some(target.clone());
            endpoint = Some(Value::new(conn.endpoint.clone(), origin));
            selected_token = conn
                .token_file
                .clone()
                .map(|p| Value::new(Credential::File(p), origin));
        } else if crate::flock::lookup_live(&target.value).is_some() {
            exn::bail!(CliError::invalid_arg(format!(
                "Unknown connection '{}' (use flock://{} to connect to the running local Flock)",
                target.value, target.value
            )));
        } else {
            exn::bail!(CliError::invalid_arg(format!(
                "Unknown connection '{}' (expected http(s)://URL, flock://<name>, or [connection.<name>])",
                target.value
            )));
        }
    }
    // A project can select an anonymous URL, but cannot supply the destination
    // for an ambient or command-line credential. A different explicit URL also
    // cannot pick up a token belonging to the environment's coordinator.
    let project_target = connect_target
        .as_ref()
        .is_some_and(|v| v.source == "project")
        || endpoint.as_ref().is_some_and(|v| v.source == "project");
    if project_target {
        if remote.token.is_some() || remote.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(
                "Explicit credentials require an explicitly selected or trusted endpoint"
            ));
        }
        if let Some(destination) = endpoint.as_ref().filter(|_| !quiet) {
            eprintln!(
                "Queries will be sent to {} (from ./goose.toml)",
                crate::client::coordinator_url(&destination.value)?
                    .origin()
                    .ascii_serialization()
            );
        }
    }
    let credential = if endpoint.is_none() || project_target {
        None
    } else {
        let explicit = remote
            .token
            .clone()
            .map(Credential::Inline)
            .or_else(|| remote.token_file.clone().map(Credential::File));
        let same_env_endpoint = env_connect
            .as_deref()
            .filter(|url| is_http_target(url))
            .map_or(named.is_none(), |url| {
                endpoint
                    .as_ref()
                    .is_some_and(|v| v.value.trim_end_matches('/') == url.trim_end_matches('/'))
            });
        explicit
            .map(|cred| Value::new(cred, "command line"))
            .or_else(|| {
                if !same_env_endpoint {
                    return None;
                }
                non_empty_env("GOOSE_TOKEN")
                    .map(Credential::Inline)
                    .or_else(|| {
                        non_empty_env("GOOSE_TOKEN_FILE").map(|p| Credential::File(p.into()))
                    })
                    .map(|cred| Value::new(cred, "environment"))
            })
            .or(selected_token)
    };
    Ok(ResolvedConnection {
        connect_target,
        endpoint,
        named,
        credential,
    })
}

/// Resolves a coordinator target and bearer credential directly from `ConnectionArgs` using the
/// same target/credential precedence and project-config trust rules as [`ClientSettings::resolve`].
pub(crate) fn resolve_coordinator_target(
    remote: &crate::cli::ConnectionArgs,
    quiet: bool,
) -> exn::Result<Option<CoordinatorTarget>, CliError> {
    let settings = Settings::load(&remote.files, false)?;
    resolve_connection_state(&settings, remote, false, quiet)?.into_target()
}

/// Resolves only the workspace location and explicit-trust flag for local non-SQL commands.
pub(crate) fn resolve_workspace_only(
    files: &crate::cli::ConfigFiles,
    workspace: Option<String>,
) -> exn::Result<(Option<String>, bool), CliError> {
    let settings = Settings::load(files, false)?;
    let configured = settings.file.client.workspace.clone();
    let explicit =
        workspace.is_some() || non_empty_env("GOOSE_WORKSPACE").is_some() || configured.is_some();
    let location = crate::workspace::location(workspace, configured, true)?;
    Ok((location, explicit))
}

impl ClientSettings {
    pub fn resolve(
        opts: &SqlOptions,
        interactive: bool,
        describe: bool,
    ) -> exn::Result<Self, CliError> {
        let settings = Settings::load(&opts.remote.files, false)?;
        let file = &settings.file;
        let configured =
            |section, key| settings.source(section, key).map_or("default", Layer::name);
        let source = |explicit, env, section, key| {
            if explicit {
                "command line"
            } else if non_empty_env(env).is_some() {
                "environment"
            } else {
                configured(section, key)
            }
        };
        let env_catalog = non_empty_env("GOOSE_CATALOG");
        let catalog = opts
            .catalog
            .clone()
            .or(env_catalog.clone())
            .or_else(|| file.client.catalog.clone());
        let ResolvedConnection {
            connect_target,
            endpoint,
            named,
            credential,
        } = resolve_connection_state(
            &settings,
            &opts.remote,
            opts.catalog.is_some() || env_catalog.is_some(),
            describe,
        )?;

        let (agent_mode, agent_mode_source) =
            crate::cli::resolve_agent_mode(opts.agent, opts.no_agent, interactive)?;
        let env_format = non_empty_env("GOOSE_FORMAT");
        let (format, agent_table) = if let Some(format) = opts.format {
            (format, false)
        } else if let Some(f) = env_format.as_deref() {
            (OutputFormat::parse(f)?, false)
        } else if agent_mode {
            (OutputFormat::Markdown, true)
        } else if interactive {
            (
                file.repl
                    .format
                    .or(file.client.format)
                    .unwrap_or(OutputFormat::Box),
                false,
            )
        } else {
            (file.client.format.unwrap_or(OutputFormat::Table), false)
        };
        let max_rows = opts.max_rows;
        let timing = if opts.timing || opts.no_timing {
            opts.timing
        } else {
            super::parse_bool_env(
                "GOOSE_TIMING",
                false,
                "GOOSE_TIMING expects true, false, 1 or 0",
            )?
            .unwrap_or_else(|| file.output.timing.unwrap_or(false))
        };
        let editor = crate::repl::EditorSettings {
            hints: file.repl.history_hints.unwrap_or(true),
            edit_mode: file.repl.edit_mode.unwrap_or_default(),
            completion: file.repl.completion.unwrap_or_default(),
            // Resolve against the starting directory so `.cd` cannot move the history file.
            history_file: non_empty_env("GOOSE_HISTORY")
                .map(PathBuf::from)
                .or_else(|| file.repl.history_file.clone())
                .and_then(|path| goose_ir::GlobalContext::current().absolute_path(path).ok())
                .or_else(crate::repl::history_path),
            history_size: file
                .repl
                .history_size
                .unwrap_or(crate::repl::DEFAULT_HISTORY_SIZE),
            color: file.repl.color.unwrap_or(true) && crate::repl::color_enabled(),
        };
        let expanded = file.repl.expanded.unwrap_or_default();
        let show_types = file.repl.show_types.unwrap_or(true);
        let max_col_width = file.repl.max_col_width.filter(|&n| n > 0);
        let float_digits = file.repl.float_digits.map(|n| n.min(15));
        let threads = platform::resolve_threads(opts.common.threads, file.execution.threads)?;
        let memory_limit = platform::resolve_memory_limit_bytes(
            opts.common.memory_limit,
            file.execution.memory_limit,
            1,
        )?;
        let scratch = platform::resolve_scratch_dir(
            opts.common.scratch_dir.as_deref(),
            file.client.scratch_dir.as_deref(),
        );
        let cache = platform::resolve_cache_settings(&opts.cache, &file.cache, scratch.as_deref())?;
        let workspace = crate::workspace::location(
            opts.workspace.clone(),
            file.client.workspace.clone(),
            endpoint.is_none() && !opts.no_workspace,
        )?;
        let mut rows = Vec::new();
        let name = named.as_ref().map_or("none", |v| v.value.as_str());
        let name_source = named.as_ref().map_or("default", |v| v.source.as_str());
        if describe {
            let mut add =
                |key, value: String, origin: &str| rows.push((key, value, origin.to_owned()));
            add(
                "connect",
                connect_target
                    .as_ref()
                    .map_or_else(|| "local".into(), |v| goose_io::redact_uri(&v.value)),
                connect_target
                    .as_ref()
                    .map_or("default", |v| v.source.as_str()),
            );
            add(
                "endpoint",
                endpoint
                    .as_ref()
                    .map_or_else(|| "local".into(), |v| goose_io::redact_uri(&v.value)),
                endpoint.as_ref().map_or("default", |v| v.source.as_str()),
            );
            let token = credential.as_ref().map_or_else(
                || "none".to_owned(),
                |v| match &v.value {
                    Credential::Inline(_) => "<set>".into(),
                    Credential::File(p) => p.display().to_string(),
                },
            );
            add(
                "credential",
                token,
                credential.as_ref().map_or("default", |v| v.source.as_str()),
            );
            add(
                "catalog",
                catalog
                    .as_deref()
                    .map_or_else(|| ":memory:".into(), goose_io::redact_uri),
                source(opts.catalog.is_some(), "GOOSE_CATALOG", "client", "catalog"),
            );
            add(
                "workspace",
                workspace
                    .as_deref()
                    .map_or_else(|| "none".into(), goose_io::redact_uri),
                source(
                    opts.workspace.is_some(),
                    "GOOSE_WORKSPACE",
                    "client",
                    "workspace",
                ),
            );
            let format_section = if interactive && file.repl.format.is_some() {
                "repl"
            } else {
                "client"
            };
            add("agent_mode", agent_mode.to_string(), &agent_mode_source);
            let (format_name, format_origin) = if agent_table {
                ("agent-markdown".to_owned(), "agent mode")
            } else {
                (
                    format.name(),
                    source(
                        opts.format.is_some(),
                        "GOOSE_FORMAT",
                        format_section,
                        "format",
                    ),
                )
            };
            add("format", format_name, format_origin);
            let effective_max_rows = max_rows.unwrap_or(if agent_table {
                crate::output::DEFAULT_AGENT_MAX_ROWS
            } else if interactive {
                40
            } else {
                0
            });
            add(
                "max_rows",
                if effective_max_rows == 0 {
                    "unlimited".to_owned()
                } else {
                    effective_max_rows.to_string()
                },
                if max_rows.is_some() {
                    "command line"
                } else if agent_table {
                    "agent mode"
                } else {
                    "default"
                },
            );
            add(
                "output.timing",
                timing.to_string(),
                source(
                    opts.timing || opts.no_timing,
                    "GOOSE_TIMING",
                    "output",
                    "timing",
                ),
            );
            add(
                "repl.format",
                file.repl.format.unwrap_or(OutputFormat::Box).name(),
                configured("repl", "format"),
            );
            add(
                "repl.history_hints",
                editor.hints.to_string(),
                configured("repl", "history_hints"),
            );
            add(
                "repl.edit_mode",
                editor.edit_mode.name().to_owned(),
                configured("repl", "edit_mode"),
            );
            add(
                "repl.history_size",
                editor.history_size.to_string(),
                configured("repl", "history_size"),
            );
            add(
                "repl.history_file",
                editor
                    .history_file
                    .as_ref()
                    .map_or_else(|| "none".into(), |p| p.display().to_string()),
                source(false, "GOOSE_HISTORY", "repl", "history_file"),
            );
            add(
                "repl.color",
                editor.color.to_string(),
                if crate::repl::color_enabled() {
                    configured("repl", "color")
                } else {
                    "environment"
                },
            );
            add(
                "repl.expanded",
                expanded.name().to_owned(),
                configured("repl", "expanded"),
            );
            add(
                "threads",
                threads.to_string(),
                source(
                    opts.common.threads.is_some(),
                    "GOOSE_THREADS",
                    "execution",
                    "threads",
                ),
            );
            add(
                "memory_limit",
                memory_limit.map_or_else(|| "unbounded".into(), |n| n.to_string()),
                source(
                    opts.common.memory_limit.is_some(),
                    "GOOSE_MEMORY_LIMIT",
                    "execution",
                    "memory_limit",
                ),
            );
            add(
                "scratch_dir",
                scratch
                    .as_deref()
                    .map_or_else(|| "none".into(), |p| p.display().to_string()),
                source(
                    opts.common.scratch_dir.is_some(),
                    "GOOSE_SCRATCH_DIR",
                    "client",
                    "scratch_dir",
                ),
            );
            add(
                "cache_dir",
                cache
                    .cache_dir
                    .as_deref()
                    .map_or_else(|| "none".into(), |p| p.display().to_string()),
                source(
                    opts.cache.cache_dir.is_some(),
                    "GOOSE_CACHE_DIR",
                    "cache",
                    "cache_dir",
                ),
            );
            add(
                "cache_disk",
                cache.cache_disk_bytes.to_string(),
                source(
                    opts.cache.cache_disk.is_some(),
                    "GOOSE_CACHE_DISK",
                    "cache",
                    "cache_disk",
                ),
            );
            add(
                "cache_memory",
                cache.cache_memory_bytes.to_string(),
                source(
                    opts.cache.cache_memory.is_some(),
                    "GOOSE_CACHE_MEMORY",
                    "cache",
                    "cache_memory",
                ),
            );
        }
        let connection_label = if named.is_some() {
            format!("{name} ({name_source})")
        } else if let Some(endpoint) = &endpoint {
            format!("endpoint ({})", endpoint.source)
        } else {
            "local".into()
        };
        // An auto-discovered project cannot redirect SQL to a remote catalog or
        // activate host credentials. Opt in with an explicit workspace (-w).
        let workspace_explicit = opts.workspace.is_some()
            || non_empty_env("GOOSE_WORKSPACE").is_some()
            || file.client.workspace.is_some();
        Ok(Self {
            workspace_explicit,
            catalog,
            workspace,
            format,
            no_header: opts.no_header,
            agent_mode,
            agent_table,
            max_rows,
            threads,
            memory_limit,
            scratch,
            cache,
            connection_label,
            connection: named.as_ref().map(|name| name.value.clone()),
            editor,
            expanded,
            show_types,
            max_col_width,
            float_digits,
            timing,
            endpoint: endpoint.map(|v| v.value),
            credential: credential.map(|v| v.value),
            rows,
        })
    }

    pub fn target(&self) -> exn::Result<Option<CoordinatorTarget>, CliError> {
        let Some(endpoint) = &self.endpoint else {
            return Ok(None);
        };
        let token = match &self.credential {
            Some(Credential::Inline(token)) => Some(token.clone()),
            Some(Credential::File(path)) => Some(super::read_token(path)?),
            None => None,
        };
        Ok(Some(CoordinatorTarget {
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            token,
        }))
    }

    pub fn show(&self, mut out: impl Write) -> exn::Result<(), CliError> {
        for (name, value, source) in &self.rows {
            writeln!(out, "{name} = {value:?}  ({source})").map_err(CliError::from_output)?;
        }
        Ok(())
    }
}
