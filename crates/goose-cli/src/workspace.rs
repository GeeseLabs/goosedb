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
use std::path::Path;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::LocalWorkspaceSource;
use goose_control::RemoteWorkspaceSource;
use goose_control::WorkspaceLoad;
use goose_control::WorkspaceSource;
use goose_control::WorkspaceSourceDocument;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::secrets::SecretRegistry;
use goose_io::workspace;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceDefaults;
use goose_io::workspace::WorkspaceFormat;
use goose_io::workspace::WorkspaceSpec;

use crate::error::CliError;
use crate::execution_log::ConsoleLog;

const MAX_SCRIPT_BYTES: usize = 8 << 20;

pub(crate) fn from_workspace_io(err: exn::Exn<IoError>) -> exn::Exn<CliError> {
    let mut cli_err = CliError::from_io(err);
    if cli_err.code == goose_ir::ErrorCode::InvalidSql {
        let mut remapped = (*cli_err).clone();
        remapped.code = goose_ir::ErrorCode::InvalidRequest;
        cli_err = cli_err.raise(remapped);
    }
    cli_err
}

fn output_format(path: &Path) -> exn::Result<WorkspaceFormat, CliError> {
    if path.file_name().is_some_and(|name| name == "Goosefile") {
        Ok(WorkspaceFormat::Toml)
    } else {
        WorkspaceFormat::from_path(path).map_err(from_workspace_io)
    }
}

pub(crate) fn init(ctx: &goose_ir::GlobalContext, path: &Path) -> exn::Result<(), CliError> {
    const STARTER: &str = r#"# Goose workspace. Validate with `goose workspace check`.
[defaults]
catalog = "lake"

# Local files under ./data (Parquet, CSV, JSON lines or .goose). Omitting `type` mounts a
# directory; other types are "cas", "iceberg", "iceberg_rest", "directory", "sample" and "remote".
[catalogs.lake]
uri = "./data"
read_only = true

# An Iceberg warehouse on object storage:
# [catalogs.warehouse]
# type = "iceberg"
# uri = "s3://bucket/warehouse"
# read_only = false

# One table over a set of files, queried as `events`:
# [tables.events]
# uri = "./data/events/*.parquet"

# Guardrails for every query in this workspace:
# [limits]
# timeout = "30s"
# max_scan = "2GiB"

# Overrides applied with `--profile prod`:
# [profiles.prod.catalogs.lake]
# uri = "s3://bucket/lake"
"#;
    let _format = output_format(path)?;
    ctx.create_host_file(path, STARTER.as_bytes())
        .map_err(|error| {
            CliError::invalid_arg(format!(
                "Cannot create workspace {}: {error}",
                path.display()
            ))
            .into()
        })
}

/// Where a command may find a Goosefile when `--workspace` names none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fallback {
    /// Nowhere, as `--no-workspace` asks.
    Nothing,
    /// `GOOSE_WORKSPACE`, then the configuration file.
    Configured,
    /// The same places, then the working directory, whose Goosefile is untrusted.
    Discovered,
}

impl Fallback {
    pub fn new(no_workspace: bool, discover: bool) -> Self {
        match (no_workspace, discover) {
            (true, _) => Self::Nothing,
            (false, false) => Self::Configured,
            (false, true) => Self::Discovered,
        }
    }
}

/// Shared Goosefile selection for `copy`, `inspect`, and `diff`.
pub(crate) struct WorkspaceSelection<'a> {
    pub files: &'a crate::cli::ConfigFiles,
    pub workspace: Option<&'a str>,
    pub no_workspace: bool,
    pub profile: Option<&'a str>,
}

impl WorkspaceSelection<'_> {
    // Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
    pub async fn local_options(
        &self,
        discover: bool,
    ) -> exn::Result<goose_dataframe::DatabaseOptions, CliError> {
        self.local_options_in(goose_ir::GlobalContext::global(), discover)
            .await
    }

    /// Opens local database options for the selected Goosefile. `discover` allows an untrusted
    /// Goosefile in the working directory.
    pub async fn local_options_in(
        &self,
        ctx: &goose_ir::GlobalContext,
        discover: bool,
    ) -> exn::Result<goose_dataframe::DatabaseOptions, CliError> {
        let (loc, explicit) = crate::config::client::resolve_workspace_only(
            ctx,
            self.files,
            self.workspace.map(str::to_owned),
            Fallback::new(self.no_workspace, discover),
        )?;
        let posture = crate::sql::local_workspace_posture(loc.is_some(), explicit)?;
        let mut options =
            goose_dataframe::DatabaseOptions::default().with_trust_posture(posture.clone());
        let spec = load_with_profile(ctx, loc.as_deref(), self.profile, posture).await?;
        if loc.is_some() {
            options.workspace = Some(spec);
        }
        Ok(options)
    }

    // Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
    pub async fn connect(
        &self,
        target: &crate::config::CoordinatorTarget,
    ) -> exn::Result<crate::client::Remote, CliError> {
        self.connect_in(goose_ir::GlobalContext::global(), target)
            .await
    }

    /// Connects a remote client whose jobs carry the selected Goosefile. Remote commands never
    /// auto-discover a Goosefile in the working directory.
    pub async fn connect_in(
        &self,
        ctx: &Arc<goose_ir::GlobalContext>,
        target: &crate::config::CoordinatorTarget,
    ) -> exn::Result<crate::client::Remote, CliError> {
        let settings = crate::config::layers::Settings::load_in(ctx, self.files, false)?.file;
        let loc = location_in(
            ctx,
            self.workspace.map(str::to_owned),
            settings.client.workspace,
            Fallback::new(self.no_workspace, false),
        )?;
        let spec = load_with_profile(
            ctx,
            loc.as_deref(),
            self.profile,
            WorkspacePosture::RemoteUntrusted,
        )
        .await?;
        crate::client::Remote::from_target(ctx, target)?
            .with_stage_execution_mode(settings.execution.stage_execution_mode)
            .with_workspace(spec)
    }
}

// Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
pub(crate) fn location(
    flag: Option<String>,
    configured: Option<String>,
    fallback: Fallback,
) -> exn::Result<Option<String>, CliError> {
    location_in(
        goose_ir::GlobalContext::global(),
        flag,
        configured,
        fallback,
    )
}

pub fn location_in(
    ctx: &goose_ir::GlobalContext,
    flag: Option<String>,
    configured: Option<String>,
    fallback: Fallback,
) -> exn::Result<Option<String>, CliError> {
    if flag.is_some() || fallback == Fallback::Nothing {
        return Ok(flag);
    }
    let explicit = crate::config::non_empty_env_in(ctx, "GOOSE_WORKSPACE").or(configured);
    if explicit.is_some() || fallback == Fallback::Configured {
        return Ok(explicit);
    }
    Ok(workspace::discover_in_dir(".")
        .map_err(CliError::from_io)?
        .map(|p| p.to_string_lossy().into_owned()))
}

pub(crate) fn profile(ctx: &goose_ir::GlobalContext, flag: Option<&str>) -> Option<String> {
    flag.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| crate::config::non_empty_env_in(ctx, "GOOSE_PROFILE"))
}

/// Keep the startup snapshot paired with the source used for editing and polling.
#[derive(Default)]
pub(crate) struct ServerWorkspace {
    pub source: Option<Arc<dyn WorkspaceSource>>,
    pub document: Option<WorkspaceSourceDocument>,
}

impl ServerWorkspace {
    pub async fn open(
        ctx: &goose_ir::GlobalContext,
        location: Option<&str>,
    ) -> exn::Result<Self, CliError> {
        let Some(uri) = location else {
            return Ok(Self::default());
        };
        if !goose_io::is_remote_uri(uri) {
            let path = goose_io::local_path_from_location(uri).map_err(CliError::from_io)?;
            let source = Arc::new(LocalWorkspaceSource::new(path));
            let doc = source.load().map_err(CliError::from_control)?;
            return Ok(Self {
                source: Some(source),
                document: Some(doc),
            });
        }
        let credentials = remote_script_credentials(ctx, uri, WorkspacePosture::TrustedHost)?;
        let source =
            Arc::new(RemoteWorkspaceSource::new(uri, credentials).map_err(CliError::from_control)?);
        let WorkspaceLoad::Loaded(doc) = source
            .load_if_changed_async(None)
            .await
            .map_err(CliError::from_control)?
        else {
            exn::bail!(CliError::internal("Missing remote workspace snapshot"));
        };
        Ok(Self {
            source: Some(source),
            document: Some(doc),
        })
    }

    pub fn snapshot(&self) -> Option<(&Arc<dyn WorkspaceSource>, &str)> {
        Some((self.source.as_ref()?, &self.document.as_ref()?.content))
    }

    pub fn text(&self) -> Option<&str> {
        let (source, text) = self.snapshot()?;
        source.local_path().is_none().then_some(text)
    }

    pub fn attach(self, control: ControlPlane) -> ControlPlane {
        let Some(source) = self.source else {
            return control;
        };
        if let Some(doc) = self.document {
            control.set_workspace_document(doc);
        }
        control.with_workspace_source(source)
    }
}

pub(crate) fn parse_remote(
    ctx: &goose_ir::GlobalContext,
    text: &str,
    selected: Option<&str>,
) -> exn::Result<WorkspaceSpec, CliError> {
    parse_text_with_profile(
        text,
        profile(ctx, selected).as_deref(),
        WorkspacePosture::RemoteUntrusted,
    )
}

pub(crate) async fn load_server_with_console(
    ctx: &goose_ir::GlobalContext,
    location: Option<&str>,
    selected: Option<&str>,
    remote: Option<&str>,
    console: ConsoleLog,
) -> exn::Result<WorkspaceSpec, CliError> {
    match remote {
        Some(text) => parse_remote(ctx, text, selected),
        None if location.is_some_and(goose_io::is_remote_uri) => exn::bail!(CliError::invalid_arg(
            "Changing the workspace source requires a restart"
        )),
        None => {
            load_with_profile_with_console(
                ctx,
                location,
                selected,
                WorkspacePosture::TrustedHost,
                console,
            )
            .await
        }
    }
}

#[cfg(feature = "test-utils")]
pub async fn load(
    ctx: &goose_ir::GlobalContext,
    location: Option<&str>,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    load_with_profile(ctx, location, None, posture).await
}

pub async fn load_with_profile(
    ctx: &goose_ir::GlobalContext,
    location: Option<&str>,
    selected_profile: Option<&str>,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    load_with_profile_with_console(
        ctx,
        location,
        selected_profile,
        posture,
        ConsoleLog::default(),
    )
    .await
}

pub(crate) async fn load_with_profile_with_console(
    ctx: &goose_ir::GlobalContext,
    location: Option<&str>,
    selected_profile: Option<&str>,
    posture: WorkspacePosture,
    console: ConsoleLog,
) -> exn::Result<WorkspaceSpec, CliError> {
    let explicit_profile = selected_profile.map(str::trim).filter(|s| !s.is_empty());
    let Some(location) = location else {
        if explicit_profile.is_some() {
            exn::bail!(CliError::invalid_arg(
                "A profile requires a Goosefile; pass -w <file> or run in a directory containing one"
            ));
        }
        return Ok(WorkspaceSpec::default());
    };
    let selected = profile(ctx, explicit_profile);
    if goose_io::is_remote_uri(location) {
        let credentials = remote_script_credentials(ctx, location, posture.clone())?;
        let source = read_remote_script(location, credentials)
            .await
            .map_err(from_workspace_io)?;
        parse_text_with_profile(
            &source,
            selected.as_deref(),
            WorkspacePosture::RemoteUntrusted,
        )
    } else {
        let path = goose_io::local_path_from_location(location).map_err(from_workspace_io)?;
        parse_local_file_with_console(ctx, &path, selected.as_deref(), posture, console)
    }
}

pub(crate) fn parse_local_file(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
    profile: Option<&str>,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    parse_local_file_with_console(ctx, path, profile, posture, ConsoleLog::default())
}

pub(crate) fn parse_local_file_with_console(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
    profile: Option<&str>,
    posture: WorkspacePosture,
    console: ConsoleLog,
) -> exn::Result<WorkspaceSpec, CliError> {
    if posture == WorkspacePosture::RemoteUntrusted {
        let format = WorkspaceFormat::from_path(path).map_err(from_workspace_io)?;
        let spec = workspace::parse_str(&read_local_script(ctx, path)?, format)
            .map_err(from_workspace_io)?
            .resolve_profile(profile)
            .map_err(from_workspace_io)?;
        spec.validate_resources(posture)
            .map_err(from_workspace_io)?;
        return Ok(spec);
    }
    let untrusted = matches!(posture, WorkspacePosture::UntrustedProject { .. });
    let loaded = workspace::load_from_path(path, profile, posture).map_err(from_workspace_io)?;
    if untrusted {
        for warning in &loaded.warnings {
            if console.is_json() {
                console.notice(
                    ctx,
                    log::Level::Warn,
                    format_args!("warning: {}", warning.message),
                );
            } else if console.shows_text(log::Level::Warn) {
                crate::output::stderr_line(format_args!("warning: {}", warning.message))?;
            }
        }
    }
    let spec = loaded.spec;
    if path.parent() == Some(Path::new("."))
        && path
            .file_name()
            .is_some_and(|f| f.to_string_lossy().starts_with("Goosefile"))
    {
        let name = spec
            .defaults
            .catalog
            .as_deref()
            .or_else(|| spec.catalogs.keys().next().map(String::as_str))
            .unwrap_or("no catalog");
        if console.is_json() {
            console.notice(
                ctx,
                log::Level::Info,
                format_args!("workspace: {} ({name})", path.display()),
            );
        } else if console.shows_text(log::Level::Info) {
            crate::output::stderr_line(format_args!("workspace: {} ({name})", path.display()))?;
        }
    }
    Ok(spec)
}

pub fn parse_text(text: &str, posture: WorkspacePosture) -> exn::Result<WorkspaceSpec, CliError> {
    parse_text_with_profile(text, None, posture)
}

fn parse_text_with_profile(
    text: &str,
    profile: Option<&str>,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    let spec = workspace::parse_str(text, WorkspaceFormat::sniff(text))
        .map_err(from_workspace_io)?
        .resolve_profile(profile)
        .map_err(from_workspace_io)?;
    spec.validate_resources(posture)
        .map_err(from_workspace_io)?;
    Ok(spec)
}

#[derive(Default, Clone)]
pub struct SessionSettings {
    pub baseline: WorkspaceDefaults,
    pub overrides: std::collections::BTreeSet<String>,
}

fn session_input(mut text: &str) -> &str {
    text = text.trim_start();
    while text.starts_with('#') || text.starts_with("//") {
        let Some((_, rest)) = text.split_once('\n') else {
            return "";
        };
        text = rest.trim_start();
    }
    text
}

pub(crate) fn is_declaration_keyword(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    // Bounded O(1) prefix check on ASCII keyword bytes so multibyte UTF-8 characters near the
    // prefix boundary can never trigger a fallback scan over the full suffix.
    for kw in [b"use".as_slice(), b"set".as_slice(), b"unset".as_slice()] {
        if bytes.len() >= kw.len()
            && bytes[..kw.len()].eq_ignore_ascii_case(kw)
            && rest[kw.len()..]
                .chars()
                .next()
                .is_none_or(char::is_whitespace)
        {
            return true;
        }
    }
    false
}

pub(crate) fn is_declaration(text: &str) -> bool {
    is_declaration_keyword(session_input(text))
}

/// Whether `stmt` starts with a `USE` context switch after skipping leading whitespace, SQL
/// comments (`--`, `/* ... */`), and declaration line comments (`#`, `//`).
pub(crate) fn is_use_statement(stmt: &str) -> bool {
    let mut rest = stmt;
    loop {
        let after_sql = crate::repl::lexer::strip_leading_ws_and_comments(rest).unwrap_or(rest);
        let after_decl = session_input(after_sql);
        if after_decl.len() == rest.len() {
            break;
        }
        rest = after_decl;
    }
    let bytes = rest.as_bytes();
    bytes.len() >= 3
        && bytes[..3].eq_ignore_ascii_case(b"use")
        && rest[3..].chars().next().is_none_or(char::is_whitespace)
}

/// Save only reusable configuration. A literal must never become a file
/// on disk or be silently replaced by a nonfunctional redaction marker.
pub(crate) fn save(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
    spec: &WorkspaceSpec,
) -> exn::Result<(), CliError> {
    if spec
        .auth
        .values()
        .any(workspace::AuthSpec::contains_literal)
    {
        exn::bail!(CliError::invalid_arg(
            "Cannot save literal credentials. Use an environment or file reference."
        ));
    }
    let format = output_format(path)?;
    goose_session::SessionContext::new()
        .validate_workspace(spec, &WorkspacePosture::TrustedHost)
        .map_err(CliError::from_dataframe)?;
    let text = workspace::to_string(spec, format).map_err(CliError::from_io)?;
    ctx.create_host_file(path, text.as_bytes()).map_err(|e| {
        CliError::invalid_arg(format!("Cannot save workspace {}: {e}", path.display())).into()
    })
}

fn keyword<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let (first, rest) = text.trim_start().split_once(char::is_whitespace)?;
    first.eq_ignore_ascii_case(word).then(|| rest.trim_start())
}

fn change_catalog(
    ctx: &goose_ir::GlobalContext,
    text: &str,
    next: &mut WorkspaceSpec,
) -> exn::Result<bool, CliError> {
    if let Some(args) = keyword(text, "attach") {
        let words = crate::sql::connection_words(args)?;
        let [uri, delimiter, name] = words.as_slice() else {
            exn::bail!(CliError::invalid_arg("Expected ATTACH 'path' AS name"));
        };
        if !delimiter.eq_ignore_ascii_case("as") || name.is_empty() || uri.is_empty() {
            exn::bail!(CliError::invalid_arg("Expected ATTACH 'path' AS name"));
        }
        if next.catalogs.contains_key(name) {
            exn::bail!(CliError::invalid_arg(format!(
                "Catalog {name} already exists"
            )));
        }
        let uri = if uri.contains("://") {
            uri.clone()
        } else {
            let absolute = std::path::absolute(uri)
                .map_err(|_| CliError::invalid_arg("Invalid catalog path"))?;
            if ctx.host_file_is_regular(&absolute) {
                let display = absolute.to_string_lossy();
                exn::bail!(CliError::invalid_arg(format!(
                    "ATTACH expects a catalog directory or URI, not a single file ('{display}'). Query the file directly or run CREATE VIEW {name} AS SELECT * FROM '{display}'."
                )));
            }
            absolute.to_string_lossy().into_owned()
        };
        let mount = goose_io::mounts::MountSpec::new(
            &uri,
            Some(name.clone()),
            [],
            &goose_io::LocationPolicy::default(),
        )
        .map_err(CliError::from_io)?;
        next.catalogs.insert(
            name.clone(),
            workspace::CatalogSpec::from_location(mount.kind, uri).map_err(CliError::from_io)?,
        );
    } else if let Some(name) = keyword(text, "detach") {
        if next.catalogs.remove(name).is_none() {
            exn::bail!(CliError::invalid_arg(format!("Unknown catalog {name}")));
        }
        if next
            .defaults
            .catalog
            .as_ref()
            .is_some_and(|db| db.split('.').next() == Some(name))
        {
            next.defaults.catalog = None;
        }
    } else if let Some(args) = keyword(text, "create").and_then(|rest| keyword(rest, "view")) {
        // Only intercept simple unqualified workspace views (`CREATE VIEW v AS <query>`).
        // Catalog-qualified views (`mart.default.v`), `IF NOT EXISTS`, column lists, and
        // `OR REPLACE` pass directly to the SQL engine so persisted Iceberg/catalog views work.
        let Some((name, sql)) = args
            .split_once(char::is_whitespace)
            .and_then(|(name, rest)| keyword(rest, "as").map(|sql| (name, sql)))
        else {
            return Ok(false);
        };
        if name.contains(['.', '/', '\\', ':', '\0', '(', ')'])
            || name.eq_ignore_ascii_case("if")
            || name.eq_ignore_ascii_case("or")
            || name.eq_ignore_ascii_case("temp")
            || name.eq_ignore_ascii_case("temporary")
        {
            return Ok(false);
        }
        if next.views.contains_key(name) {
            exn::bail!(CliError::invalid_arg(format!("View {name} already exists")));
        }
        if next
            .defaults
            .catalog
            .as_deref()
            .and_then(|name| name.split('.').next())
            .and_then(|name| next.catalogs.get(name))
            .is_some_and(|catalog| {
                !catalog.is_read_only()
                    && matches!(
                        catalog,
                        workspace::CatalogSpec::Iceberg { .. }
                            | workspace::CatalogSpec::IcebergRest { .. }
                            | workspace::CatalogSpec::Remote { .. }
                    )
            })
        {
            return Ok(false);
        }
        next.views.insert(
            name.to_owned(),
            workspace::ViewSpec {
                sql: sql.to_owned(),
                description: None,
            },
        );
    } else if let Some(rest) = keyword(text, "drop").and_then(|rest| keyword(rest, "view")) {
        // Intercept existing unqualified workspace views (including `DROP VIEW IF EXISTS <name>`),
        // and forward catalog views or absent views directly to the SQL engine.
        let name = keyword(rest, "if")
            .and_then(|rest| keyword(rest, "exists"))
            .unwrap_or(rest)
            .trim();
        if name.is_empty()
            || name.split_whitespace().nth(1).is_some()
            || name.contains(['.', '/', '\\', ':', '\0'])
            || next.views.remove(name).is_none()
        {
            return Ok(false);
        }
    } else {
        return Ok(false);
    }
    Ok(true)
}

pub struct WorkspaceEditState<'a> {
    pub current: &'a WorkspaceSpec,
    pub baseline: &'a WorkspaceSpec,
    pub layers: &'a mut SessionSettings,
    pub posture: WorkspacePosture,
}

pub fn edit(
    ctx: &goose_ir::GlobalContext,
    text: &str,
    state: WorkspaceEditState<'_>,
    out: &mut dyn Write,
    apply: impl FnOnce(WorkspaceSpec) -> exn::Result<(), CliError>,
) -> exn::Result<bool, CliError> {
    let WorkspaceEditState {
        current,
        baseline,
        layers,
        posture,
    } = state;
    let text = text.trim().trim_end_matches(';').trim_end();
    // Dot commands match without regard to case, as the REPL dispatcher does.
    let command_args = |name: &str| {
        text.get(..name.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(name))
            .map(|_| &text[name.len()..])
            .filter(|s| s.is_empty() || s.starts_with(char::is_whitespace))
    };
    if let Some(args) = command_args(".settings") {
        let key = args.trim();
        let defaults = serde_json::json!(current.defaults);
        for (k, v) in defaults.as_object().into_iter().flatten() {
            if key.is_empty() || key == k {
                let source = if layers.overrides.contains(k) {
                    "session"
                } else {
                    "Goosefile"
                };
                writeln!(out, "{k} = {v} ({source})").map_err(crate::repl::output_error)?;
            }
        }
        if (key.is_empty() || key == "stage_execution_mode")
            && posture == WorkspacePosture::TrustedHost
        {
            writeln!(out, "stage_execution_mode = auto (engine default)")
                .map_err(crate::repl::output_error)?;
        } else if !key.is_empty() && key != "stage_execution_mode" && defaults.get(key).is_none() {
            writeln!(out, "{key} (no workspace value)").map_err(crate::repl::output_error)?;
        }
    } else if is_declaration(text) {
        let mut next = current.clone();
        let (verb, _) = session_input(text)
            .split_once(char::is_whitespace)
            .ok_or_else(|| CliError::invalid_arg("Missing session setting"))?;
        if verb.eq_ignore_ascii_case("use") {
            let Ok(Some(goose_control::ContextStatement::Use {
                database,
                namespace,
            })) = goose_control::parse_context_sql(text)
            else {
                return Ok(false);
            };
            if database.eq_ignore_ascii_case("memory") {
                // Delegate `USE memory` to the SQL engine / remote client so file-based
                // warehouses clear their baseline `main` default and print confirmation.
                return Ok(false);
            }
            if let Some(cat) = next
                .catalogs
                .keys()
                .find(|k| k.eq_ignore_ascii_case(&database))
                .cloned()
            {
                let target = match namespace {
                    Some(ns) => format!("{cat}.{ns}"),
                    None => cat,
                };
                next.defaults.catalog = Some(target);
            } else {
                // Delegate non-workspace catalogs (mounted/server-side catalogs or unknown
                // names) to the SQL engine / remote catalog validator.
                return Ok(false);
            }
        } else {
            return Ok(false);
        }
        next.validate_resources(posture)
            .map_err(CliError::from_io)?;
        apply(next)?;
    } else if let Some(args) = command_args(".workspace") {
        let args = args.trim();
        let (verb, path) = args
            .split_once(char::is_whitespace)
            .map_or((args, ""), |(verb, path)| (verb, path.trim()));
        match (verb.to_ascii_lowercase().as_str(), path) {
            ("" | "show", "") => writeln!(
                out,
                "{}",
                workspace::to_string(&current.redacted(), WorkspaceFormat::Toml)
                    .map_err(CliError::from_io)?
            )
            .map_err(crate::repl::output_error)?,
            ("init", path) => {
                let path = crate::repl::expand_path(if path.is_empty() {
                    "Goosefile.toml"
                } else {
                    path
                });
                init(ctx, &path)?;
                writeln!(out, "Created {}", path.display()).map_err(crate::repl::output_error)?;
            }
            ("save", path) => {
                let path = crate::repl::expand_path(if path.is_empty() {
                    "Goosefile.toml"
                } else {
                    path
                });
                save(ctx, &path, current)?;
                writeln!(out, "Saved {}", path.display()).map_err(crate::repl::output_error)?;
            }
            ("reset", "") => {
                apply(baseline.clone())?;
                *layers = SessionSettings {
                    baseline: baseline.defaults.clone(),
                    ..Default::default()
                };
            }
            ("load", path) if !path.is_empty() => {
                let path = crate::repl::expand_path(path);
                let selected = profile(ctx, None);
                let spec = parse_local_file(ctx, &path, selected.as_deref(), posture)?;
                let base = spec.defaults.clone();
                apply(spec)?;
                *layers = SessionSettings {
                    baseline: base,
                    ..Default::default()
                };
            }
            _ => exn::bail!(CliError::invalid_arg(
                "Expected .workspace [show|init [path]|load <file>|save [path]|reset]"
            )),
        }
    } else if posture == WorkspacePosture::TrustedHost
        && ["attach", "detach", "create", "drop"]
            .iter()
            .any(|word| keyword(text, word).is_some())
    {
        let mut next = current.clone();
        if !change_catalog(ctx, text, &mut next)? {
            return Ok(false);
        }
        next.validate_resources(posture)
            .map_err(CliError::from_io)?;
        apply(next)?;
    } else {
        return Ok(false);
    }
    Ok(true)
}

pub(crate) fn read_local_script(
    host: &goose_ir::GlobalContext,
    path: &Path,
) -> exn::Result<String, CliError> {
    if goose_io::is_stdin_location(&path.to_string_lossy()) || !host.host_file_is_regular(path) {
        exn::bail!(CliError::invalid_arg(format!(
            "Workspace is not a regular file: {}",
            path.display()
        )));
    }
    let script = host
        .read_host_file_limited(path, MAX_SCRIPT_BYTES + 1)
        .map_err(|error| {
            CliError::invalid_arg(format!("Cannot read workspace {}: {error}", path.display()))
        })?;
    if script.len() > MAX_SCRIPT_BYTES {
        exn::bail!(CliError::invalid_arg(format!(
            "Workspace {} exceeds 8 MiB",
            path.display()
        )));
    }
    String::from_utf8(script).map_err(|error| {
        CliError::invalid_arg(format!("Cannot read workspace {}: {error}", path.display())).into()
    })
}

pub fn remote_script_credentials(
    ctx: &goose_ir::GlobalContext,
    location: &str,
    posture: WorkspacePosture,
) -> exn::Result<StorageCredentials, CliError> {
    if posture == WorkspacePosture::RemoteUntrusted {
        return Ok(StorageCredentials::default());
    }
    let Some(path) = crate::config::non_empty_env_in(ctx, "GOOSE_WORKSPACE_AUTH_FILE") else {
        return Ok(StorageCredentials::default());
    };
    let spec = parse_text(&read_local_script(ctx, Path::new(&path))?, posture.clone())?;
    let mut registry = SecretRegistry::default();
    for (name, definition) in &spec.auth {
        if let Some(secret) =
            workspace::compile_auth(name, definition, &posture).map_err(CliError::from_io)?
        {
            registry.insert(secret);
        }
    }
    let secret = registry
        .for_object_location(location, true)
        .ok_or_else(|| {
            CliError::invalid_arg("Workspace authentication file has no matching scoped secret")
        })?;
    secret
        .storage_credentials(location)
        .map_err(CliError::from_io)
}

async fn read_remote_script(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<String, IoError> {
    let store = OpenDalObjectStore::from_uri(location, credentials)?;
    let len = store.file_len(location).await?;
    if len > MAX_SCRIPT_BYTES as u64 {
        exn::bail!(IoError::invalid_sql("Workspace exceeds 8 MiB"));
    }
    if len == 0 {
        return Ok(String::new());
    }
    let bytes = store.get_range(location, 0, len as usize).await?;
    String::from_utf8(bytes.to_vec())
        .map_err(|_| IoError::invalid_sql("Workspace must be valid UTF-8").into())
}
