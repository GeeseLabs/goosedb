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

pub(crate) type ComputeConnections = std::collections::BTreeMap<String, super::NamedConnection>;

pub struct ClientSettings {
    pub compute: ComputeConnections,
    pub warehouse: Option<String>,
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
    /// Named connection or Flock selected for remote execution, if any.
    pub connection: Option<String>,
    pub editor: crate::repl::EditorSettings,
    pub expanded: crate::config::ExpandedMode,
    pub show_types: bool,
    pub max_col_width: Option<usize>,
    pub float_digits: Option<usize>,
    pub pager: crate::config::PagerMode,
    pub timing: bool,
    endpoint: Option<String>,
    credential: Option<Credential>,
    rows: Vec<(&'static str, String, String)>,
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
        let env_endpoint = non_empty_env("GOOSE_ENDPOINT");
        let env_connection = non_empty_env("GOOSE_CONNECTION");
        let env_warehouse = non_empty_env("GOOSE_WAREHOUSE");
        let warehouse = opts
            .warehouse
            .clone()
            .or(env_warehouse.clone())
            .or_else(|| file.client.warehouse.clone());
        // Choose local warehouse, URL or named connection at each precedence level.
        let (direct, named) = if let Some(url) = &opts.remote.endpoint {
            (Some(Value::new(url.clone(), "command line")), None)
        } else if let Some(name) = &opts.remote.connection {
            (None, Some(Value::new(name.clone(), "command line")))
        } else if opts.warehouse.is_some() || env_warehouse.is_some() {
            (None, None)
        } else if let Some(url) = &env_endpoint {
            (Some(Value::new(url.clone(), "environment")), None)
        } else if let Some(name) = env_connection {
            (None, Some(Value::new(name, "environment")))
        } else {
            (
                None,
                file.client
                    .connection
                    .as_ref()
                    .map(|n| Value::new(n.clone(), configured("client", "connection"))),
            )
        };
        let mut endpoint = direct;
        let mut selected_token = None;
        if let Some(name) = &named {
            if let Some(conn) = file.connection.get(&name.value) {
                if name.source == "project" && conn.token_file.is_some() {
                    exn::bail!(CliError::invalid_arg(
                        "Select the authenticated connection with --connection, GOOSE_CONNECTION or a trusted default"
                    ));
                }
                let origin = configured("connection", &name.value);
                endpoint = Some(Value::new(conn.endpoint.clone(), origin));
                selected_token = conn
                    .token_file
                    .clone()
                    .map(|p| Value::new(Credential::File(p), origin));
            } else if name.source != "project"
                && let Some((flock_endpoint, token_file)) = crate::flock::lookup_live(&name.value)
            {
                endpoint = Some(Value::new(flock_endpoint, "local flock"));
                selected_token = Some(Value::new(Credential::File(token_file), "local flock"));
            } else {
                exn::bail!(CliError::invalid_arg(format!(
                    "Unknown connection or Flock '{}'",
                    name.value
                )));
            }
        }
        // A project can select an anonymous URL, but cannot supply the destination
        // for an ambient or command-line credential. A different explicit URL also
        // cannot pick up a token belonging to the environment's coordinator.
        let project_target = named.as_ref().is_some_and(|v| v.source == "project")
            || endpoint.as_ref().is_some_and(|v| v.source == "project");
        if project_target {
            if opts.remote.token.is_some() || opts.remote.token_file.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "Explicit credentials require an explicitly selected or trusted endpoint"
                ));
            }
            if let Some(destination) = endpoint.as_ref().filter(|_| !describe) {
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
            let explicit = opts
                .remote
                .token
                .clone()
                .map(Credential::Inline)
                .or_else(|| opts.remote.token_file.clone().map(Credential::File));
            let same_env_endpoint = env_endpoint.as_ref().map_or(named.is_none(), |url| {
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
            match non_empty_env("GOOSE_TIMING").as_deref() {
                None => file.output.timing.unwrap_or(false),
                Some("true" | "1") => true,
                Some("false" | "0") => false,
                _ => exn::bail!(CliError::invalid_arg(
                    "GOOSE_TIMING expects true, false, 1 or 0"
                )),
            }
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
        let pager = file.repl.pager.unwrap_or_else(|| {
            if non_empty_env("GOOSE_PAGER").is_some() {
                crate::config::PagerMode::Auto
            } else {
                crate::config::PagerMode::Off
            }
        });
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
            add("connection", name.to_owned(), name_source);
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
                "warehouse",
                warehouse
                    .as_deref()
                    .map_or_else(|| ":memory:".into(), goose_io::redact_uri),
                source(
                    opts.warehouse.is_some(),
                    "GOOSE_WAREHOUSE",
                    "client",
                    "warehouse",
                ),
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
        // An auto-discovered project cannot redirect SQL to a connection or
        // activate that connection's credential. Opt in with an explicit workspace.
        let mut compute = ComputeConnections::new();
        if opts.workspace.is_some()
            || non_empty_env("GOOSE_WORKSPACE").is_some()
            || file.client.workspace.is_some()
        {
            for (key, connection) in &file.connection {
                if settings.source("connection", key) != Some(Layer::Project) {
                    compute.insert(key.clone(), connection.clone());
                }
            }
        }
        Ok(Self {
            compute,
            warehouse,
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
            pager,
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
