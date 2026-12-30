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

#[cfg(feature = "test-utils")]
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use crate::cli::OutputFormat;
use crate::cli::SqlOptions;
use crate::config::ByteSize;
use crate::config::CoordinatorTarget;
use crate::config::DurationSecs;
use crate::config::StageExecutionModeArg;
use crate::config::layers::Layer;
use crate::config::layers::Settings;
use crate::config::non_empty_env_in;
use crate::error::CliError;
use crate::platform;
use crate::workspace::Fallback;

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
    pub ascii: bool,
    pub no_header: bool,
    pub agent_mode: bool,
    pub agent_table: bool,
    /// Report errors as single-line JSON envelopes rather than human text.
    pub json_errors: bool,
    pub max_rows: Option<usize>,
    pub null_value: Option<String>,
    pub ai_cmd: Option<String>,
    pub threads: usize,
    pub memory_limit: Option<usize>,
    pub scratch: Option<PathBuf>,
    pub cache: goose_io::CacheSettings,
    pub timeout: Option<Duration>,
    pub max_scan_bytes: Option<u64>,
    pub stage_execution_mode: Option<StageExecutionModeArg>,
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
    #[cfg(feature = "test-utils")]
    rows: Vec<(&'static str, String, String)>,
}

fn is_http_target(target: &str) -> bool {
    target.starts_with("http://") || target.starts_with("https://")
}

/// Resolve a remote `--connect` / `.connect` target (`http(s)://...`, `flock://<name>`, or
/// `[connection.<name>]`) into a `CoordinatorTarget`.
pub(crate) fn resolve_remote_target(
    ctx: &goose_ir::GlobalContext,
    target: &str,
    explicit_token: Option<String>,
    files: &crate::cli::ConfigFiles,
) -> exn::Result<Option<crate::config::CoordinatorTarget>, CliError> {
    resolve_remote_target_with_console(
        ctx,
        target,
        explicit_token,
        files,
        crate::execution_log::ConsoleLog::default(),
    )
}

pub(crate) fn resolve_remote_target_with_console(
    ctx: &goose_ir::GlobalContext,
    target: &str,
    explicit_token: Option<String>,
    files: &crate::cli::ConfigFiles,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<crate::config::CoordinatorTarget>, CliError> {
    if is_http_target(target) {
        return Ok(Some(crate::config::CoordinatorTarget {
            endpoint: target.to_owned(),
            token: explicit_token,
        }));
    }
    if let Some(flock_name) = target.strip_prefix("flock://") {
        let Some((endpoint, token_file)) = crate::flock::lookup_live(ctx, flock_name) else {
            exn::bail!(crate::flock::not_running(ctx, flock_name));
        };
        let token = match explicit_token {
            Some(t) => Some(t),
            None => Some(crate::config::read_token_with_console(
                ctx,
                &token_file,
                console,
            )?),
        };
        return Ok(Some(crate::config::CoordinatorTarget { endpoint, token }));
    }
    let settings = Settings::load_in(ctx, files, false)?;
    if let Some(conn) = settings.file.connection.get(target) {
        let token = match explicit_token {
            Some(t) => Some(t),
            None => conn
                .token_file
                .as_deref()
                .map(|path| crate::config::read_token_with_console(ctx, path, console))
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
    fn into_target_with_console(
        self,
        ctx: &goose_ir::GlobalContext,
        console: crate::execution_log::ConsoleLog,
    ) -> exn::Result<Option<CoordinatorTarget>, CliError> {
        let Some(endpoint) = self.endpoint else {
            return Ok(None);
        };
        let token = match self.credential.map(|v| v.value) {
            Some(Credential::Inline(token)) => Some(token),
            Some(Credential::File(path)) => {
                Some(crate::config::read_token_with_console(ctx, &path, console)?)
            }
            None => None,
        };
        Ok(Some(CoordinatorTarget {
            endpoint: endpoint.value.trim_end_matches('/').to_owned(),
            token,
        }))
    }
}

fn resolve_connection_state(
    ctx: &goose_ir::GlobalContext,
    settings: &Settings,
    remote: &crate::cli::ConnectionArgs,
    has_local_catalog: bool,
    flock_admin: bool,
) -> exn::Result<ResolvedConnection, CliError> {
    let file = &settings.file;
    let configured = |section, key| settings.source(section, key).map_or("default", Layer::name);
    let env_connect = non_empty_env_in(ctx, "GOOSE_CONNECT");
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
            let lookup = if flock_admin {
                crate::flock::lookup_live_admin(ctx, flock_name)
            } else {
                crate::flock::lookup_live(ctx, flock_name)
            };
            let Some((flock_endpoint, token_file)) = lookup else {
                exn::bail!(crate::flock::not_running(ctx, flock_name));
            };
            named = Some(target.clone());
            endpoint = Some(Value::new(flock_endpoint, "local flock"));
            selected_token = Some(Value::new(Credential::File(token_file), "local flock"));
        } else if let Some(conn) = file.connection.get(&target.value) {
            let origin = configured("connection", &target.value);
            named = Some(target.clone());
            endpoint = Some(Value::new(conn.endpoint.clone(), origin));
            selected_token = conn
                .token_file
                .clone()
                .map(|p| Value::new(Credential::File(p), origin));
        } else if crate::flock::lookup_live(ctx, &target.value).is_some() {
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
    let credential = if endpoint.is_none() {
        if remote.token.is_some() || remote.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(
                "Explicit credentials require --connect (-C) to select a coordinator"
            ));
        }
        None
    } else {
        let explicit = remote
            .token
            .clone()
            .map(Credential::Inline)
            .or_else(|| remote.token_file.clone().map(Credential::File));
        let is_flock = named
            .as_ref()
            .is_some_and(|n| n.value.starts_with("flock://"));
        let same_env_endpoint = match env_connect.as_deref() {
            Some(url) if is_http_target(url) => endpoint
                .as_ref()
                .is_some_and(|v| v.value.trim_end_matches('/') == url.trim_end_matches('/')),
            Some(env_target) if is_flock => named.as_ref().is_some_and(|n| n.value == env_target),
            Some(_) => false,
            None => named.is_none() || is_flock,
        };
        explicit
            .map(|cred| Value::new(cred, "command line"))
            .or_else(|| {
                if !same_env_endpoint {
                    return None;
                }
                non_empty_env_in(ctx, "GOOSE_TOKEN")
                    .map(Credential::Inline)
                    .or_else(|| {
                        non_empty_env_in(ctx, "GOOSE_TOKEN_FILE")
                            .map(|p| Credential::File(p.into()))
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

// Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
pub(crate) fn resolve_coordinator_target(
    remote: &crate::cli::ConnectionArgs,
) -> exn::Result<Option<CoordinatorTarget>, CliError> {
    resolve_coordinator_target_in(goose_ir::GlobalContext::global(), remote)
}

/// Resolves a coordinator target and bearer credential directly from `ConnectionArgs` using the
/// same target/credential precedence as [`ClientSettings::resolve`].
pub(crate) fn resolve_coordinator_target_in(
    ctx: &goose_ir::GlobalContext,
    remote: &crate::cli::ConnectionArgs,
) -> exn::Result<Option<CoordinatorTarget>, CliError> {
    resolve_coordinator_target_with_console(
        ctx,
        remote,
        crate::execution_log::ConsoleLog::default(),
    )
}

/// Resolves a coordinator target and bearer credential directly from `ConnectionArgs` using the
/// same target/credential precedence as [`ClientSettings::resolve`].
pub(crate) fn resolve_coordinator_target_with_console(
    ctx: &goose_ir::GlobalContext,
    remote: &crate::cli::ConnectionArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<CoordinatorTarget>, CliError> {
    let settings = Settings::load_in(ctx, &remote.files, false)?;
    resolve_connection_state(ctx, &settings, remote, false, false)?
        .into_target_with_console(ctx, console)
}

/// Resolves a coordinator target for cluster-admin management commands (`goose worker
/// list|drain|undrain` and `goose workspace reload`), selecting `admin.token` on local
/// `flock://<name>` targets unless an explicit `--token*` or `GOOSE_TOKEN*` override was passed.
pub(crate) fn resolve_admin_coordinator_target(
    ctx: &goose_ir::GlobalContext,
    remote: &crate::cli::ConnectionArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<CoordinatorTarget>, CliError> {
    let settings = Settings::load_in(ctx, &remote.files, false)?;
    resolve_connection_state(ctx, &settings, remote, false, true)?
        .into_target_with_console(ctx, console)
}

/// Resolves only the workspace location and explicit-trust flag for local non-SQL commands.
pub(crate) fn resolve_workspace_only(
    ctx: &goose_ir::GlobalContext,
    files: &crate::cli::ConfigFiles,
    workspace: Option<String>,
    fallback: Fallback,
) -> exn::Result<(Option<String>, bool), CliError> {
    let settings = Settings::load_in(ctx, files, false)?;
    let configured = settings.file.client.workspace.clone();
    let explicit = workspace.is_some()
        || (fallback != Fallback::Nothing
            && (non_empty_env_in(ctx, "GOOSE_WORKSPACE").is_some() || configured.is_some()));
    let location = crate::workspace::location_in(ctx, workspace, configured, fallback)?;
    Ok((location, explicit))
}

impl ClientSettings {
    pub fn resolve(
        ctx: &goose_ir::GlobalContext,
        opts: &SqlOptions,
        interactive: bool,
        describe: bool,
    ) -> exn::Result<Self, CliError> {
        let settings = Settings::load_in(ctx, &opts.remote.files, false)?;
        let file = &settings.file;
        let configured =
            |section, key| settings.source(section, key).map_or("default", Layer::name);
        let source = |explicit, env, section, key| {
            if explicit {
                "command line"
            } else if non_empty_env_in(ctx, env).is_some() {
                "environment"
            } else {
                configured(section, key)
            }
        };
        let env_catalog = non_empty_env_in(ctx, "GOOSE_CATALOG");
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
            ctx,
            &settings,
            &opts.remote,
            opts.catalog.is_some() || env_catalog.is_some(),
            false,
        )?;

        let (agent_mode, agent_mode_source) =
            crate::cli::resolve_agent_mode(ctx, opts.agent, opts.no_agent, interactive)?;
        let explicit_agent = crate::cli::agent_mode_is_explicit(agent_mode, &agent_mode_source);
        let env_format = non_empty_env_in(ctx, "GOOSE_FORMAT");
        let env_format = env_format.as_deref().map(OutputFormat::parse).transpose()?;
        let configured_format = opts.format.or(env_format).or(file.client.format);
        // Precedence: --agent / --format, GOOSE_FORMAT, [client].format, then agent mode inferred
        // from the environment.
        let (format, agent_table) = if let Some(format) = opts.format {
            (format, false)
        } else if let Some(f) = env_format {
            (f, false)
        } else if agent_mode && !opts.expanded && (explicit_agent || file.client.format.is_none()) {
            (OutputFormat::Markdown, true)
        } else {
            (file.client.format.unwrap_or(OutputFormat::Table), false)
        };
        let log_json = non_empty_env_in(ctx, "GOOSE_LOG_FORMAT")
            .is_some_and(|raw| raw.trim().eq_ignore_ascii_case("json"));
        let json_errors =
            crate::cli::decide_json_errors(explicit_agent, configured_format, log_json);
        let ascii = opts.ascii || file.client.ascii.unwrap_or(false);
        let max_rows = opts.max_rows.or(file.client.max_rows);
        let null_value = file.client.null_value.clone();
        let ai_cmd = non_empty_env_in(ctx, "GOOSE_AI_CMD").or_else(|| file.client.ai_cmd.clone());
        let timing = if opts.timing || opts.no_timing {
            opts.timing
        } else {
            crate::config::parse_bool_env(
                ctx,
                "GOOSE_TIMING",
                false,
                "GOOSE_TIMING expects true, false, 1 or 0",
            )?
            .unwrap_or_else(|| file.client.timing.unwrap_or(false))
        };
        let editor = crate::repl::EditorSettings {
            hints: file.client.history_hints.unwrap_or(true),
            edit_mode: file.client.edit_mode.unwrap_or_default(),
            completion: file.client.completion.unwrap_or_default(),
            // Resolve against the starting directory so `.cd` cannot move the history file.
            history_file: crate::repl::history::resolve_path(ctx, file.client.history_file.clone()),
            history_size: file
                .client
                .history_size
                .unwrap_or(crate::repl::DEFAULT_HISTORY_SIZE),
            color: file.client.color.unwrap_or(true) && crate::repl::color_enabled(),
        };
        let expanded = if opts.expanded {
            crate::config::ExpandedMode::On
        } else {
            file.client.expanded.unwrap_or_default()
        };
        let show_types = file.client.show_types.unwrap_or(true);
        let max_col_width = file.client.max_col_width.filter(|&n| n > 0);
        let float_digits = file.client.float_digits.map(|n| n.min(15));
        let threads = platform::resolve_threads(ctx, opts.common.threads, file.execution.threads)?;
        let memory_limit = platform::resolve_memory_limit_bytes(
            ctx,
            opts.common.memory_limit,
            file.execution.memory_limit,
            1,
        )?;
        let scratch = platform::resolve_scratch_dir(
            ctx,
            opts.common.scratch_dir.as_deref(),
            file.execution.scratch_dir.as_deref(),
        );
        let cache = platform::resolve_cache_settings(
            ctx,
            &opts.cache,
            &file.execution,
            scratch.as_deref(),
        )?;
        let timeout = platform::resolve_default_timeout(ctx, None, file.execution.timeout)?
            .map(DurationSecs::as_duration);
        let max_scan_bytes =
            platform::resolve_size(ctx, None, "GOOSE_DEFAULT_MAX_SCAN", file.execution.max_scan)?
                .map(ByteSize::as_u64);
        let stage_execution_mode = file.execution.stage_execution_mode;
        let workspace_fallback = Fallback::new(opts.no_workspace, endpoint.is_none());
        let workspace = crate::workspace::location_in(
            ctx,
            opts.workspace.clone(),
            file.client.workspace.clone(),
            workspace_fallback,
        )?;
        let name = named.as_ref().map_or("none", |v| v.value.as_str());
        let name_source = named.as_ref().map_or("default", |v| v.source.as_str());
        #[cfg(not(feature = "test-utils"))]
        let _ = (
            describe,
            &connect_target,
            &source,
            &configured,
            &agent_mode_source,
        );
        #[cfg(feature = "test-utils")]
        let mut rows = Vec::new();
        #[cfg(feature = "test-utils")]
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
                if opts.no_workspace && opts.workspace.is_none() {
                    "command line"
                } else {
                    source(
                        opts.workspace.is_some(),
                        "GOOSE_WORKSPACE",
                        "client",
                        "workspace",
                    )
                },
            );
            add("agent_mode", agent_mode.to_string(), &agent_mode_source);
            let (format_name, format_origin) = if agent_table {
                ("agent-markdown".to_owned(), "agent mode")
            } else {
                (
                    format.name(),
                    source(opts.format.is_some(), "GOOSE_FORMAT", "client", "format"),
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
                if opts.max_rows.is_some() {
                    "command line"
                } else if file.client.max_rows.is_some() {
                    configured("client", "max_rows")
                } else if agent_table {
                    "agent mode"
                } else {
                    "default"
                },
            );
            add(
                "client.timing",
                timing.to_string(),
                source(
                    opts.timing || opts.no_timing,
                    "GOOSE_TIMING",
                    "client",
                    "timing",
                ),
            );
            add(
                "client.expanded",
                expanded.name().to_owned(),
                if opts.expanded {
                    "command line"
                } else {
                    configured("client", "expanded")
                },
            );
            add(
                "client.history_hints",
                editor.hints.to_string(),
                configured("client", "history_hints"),
            );
            add(
                "client.edit_mode",
                editor.edit_mode.name().to_owned(),
                configured("client", "edit_mode"),
            );
            add(
                "client.history_size",
                editor.history_size.to_string(),
                configured("client", "history_size"),
            );
            add(
                "client.history_file",
                editor
                    .history_file
                    .as_ref()
                    .map_or_else(|| "none".into(), |p| p.display().to_string()),
                source(false, "GOOSE_HISTORY", "client", "history_file"),
            );
            add(
                "client.color",
                editor.color.to_string(),
                if crate::repl::color_enabled() {
                    configured("client", "color")
                } else {
                    "environment"
                },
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
                    "execution",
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
                    "execution",
                    "cache_dir",
                ),
            );
            add(
                "cache_disk",
                cache.cache_disk_bytes.to_string(),
                source(
                    opts.cache.cache_disk.is_some(),
                    "GOOSE_CACHE_DISK",
                    "execution",
                    "cache_disk",
                ),
            );
            add(
                "cache_memory",
                cache.cache_memory_bytes.to_string(),
                source(
                    opts.cache.cache_memory.is_some(),
                    "GOOSE_CACHE_MEMORY",
                    "execution",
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
            || (!opts.no_workspace
                && (non_empty_env_in(ctx, "GOOSE_WORKSPACE").is_some()
                    || file.client.workspace.is_some()));
        Ok(Self {
            workspace_explicit,
            catalog,
            workspace,
            format,
            ascii,
            no_header: opts.no_header,
            agent_mode,
            agent_table,
            json_errors,
            max_rows,
            null_value,
            ai_cmd,
            threads,
            memory_limit,
            scratch,
            cache,
            timeout,
            max_scan_bytes,
            stage_execution_mode,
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
            #[cfg(feature = "test-utils")]
            rows,
        })
    }

    pub fn target(
        &self,
        ctx: &goose_ir::GlobalContext,
    ) -> exn::Result<Option<CoordinatorTarget>, CliError> {
        self.target_with_console(ctx, crate::execution_log::ConsoleLog::default())
    }

    pub(crate) fn target_with_console(
        &self,
        ctx: &goose_ir::GlobalContext,
        console: crate::execution_log::ConsoleLog,
    ) -> exn::Result<Option<CoordinatorTarget>, CliError> {
        let Some(endpoint) = &self.endpoint else {
            return Ok(None);
        };
        let token = match &self.credential {
            Some(Credential::Inline(token)) => Some(token.clone()),
            Some(Credential::File(path)) => {
                Some(crate::config::read_token_with_console(ctx, path, console)?)
            }
            None => None,
        };
        Ok(Some(CoordinatorTarget {
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            token,
        }))
    }

    #[cfg(feature = "test-utils")]
    pub fn show(&self, mut out: impl Write) -> exn::Result<(), CliError> {
        for (name, value, source) in &self.rows {
            writeln!(out, "{name} = {value:?}  ({source})").map_err(CliError::from_output)?;
        }
        Ok(())
    }
}
