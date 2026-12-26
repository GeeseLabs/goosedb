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

//! Redacted configuration export for `goose config export` and REPL `.config export`.
//!
//! Inline secrets (`auth.token`, `auth.tokens`, `auth.hmac_secret`) are never serialized and
//! every URI field (including OIDC/HMAC issuer & JWKS endpoints) is scrubbed via
//! `goose_io::redact_uri` so exported files can be checked into version control or passed
//! directly back to `--config`.

use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use super::ServerConfigFile;
use super::layers::Settings;
use super::non_empty_env;
use super::parse_env_duration_secs;
use super::parse_env_size;
use super::parse_env_usize;
use super::resolve_allow_local_paths;
use super::resolve_bool_env;
use super::resolve_grants;
use crate::cli::ConfigExportArgs;
use crate::cli::ConfigExportFormat;
use crate::error::CliError;

pub(crate) fn run(args: ConfigExportArgs) -> exn::Result<(), CliError> {
    let rendered = render_cli_export(&args)?;
    if let Some(path) = args.output.as_deref() {
        write_exported_file(path, &rendered)?;
        crate::output::stderr_line(format_args!("Exported configuration to {}", path.display()))?;
    } else {
        let mut out = std::io::stdout().lock();
        out.write_all(rendered.as_bytes())
            .map_err(CliError::from_output)?;
    }
    Ok(())
}

/// Resolves layered config + non-secret environment overrides + explicit `--grant` arguments
/// and formats the resulting redacted [`ServerConfigFile`].
pub fn render_cli_export(args: &ConfigExportArgs) -> exn::Result<String, CliError> {
    let include_server = args.server || !args.grants.is_empty();
    let settings = Settings::load(&args.files, include_server)?;
    let mut cfg = settings.file;
    apply_env_overrides(&mut cfg, include_server)?;
    if include_server {
        let grants = resolve_grants(&args.grants, &cfg.server.grants)?;
        if !grants.is_empty() {
            cfg.server.grants = grants.into_iter().map(|g| g.to_string()).collect();
        }
    } else {
        cfg.server = Default::default();
        cfg.auth = Default::default();
        cfg.access = Default::default();
        cfg.pool = Default::default();
    }
    render_redacted_config(&cfg, args.format)
}

/// Scrubs inline credentials and URI secrets from `cfg`, prunes empty sections and arrays so
/// exported files compose safely across config layers, and serializes to TOML or JSON.
pub(crate) fn render_redacted_config(
    cfg: &ServerConfigFile,
    format: ConfigExportFormat,
) -> exn::Result<String, CliError> {
    let scrubbed = redact_config(cfg);
    let mut text = match format {
        ConfigExportFormat::Toml => {
            let mut value = toml::Value::try_from(&scrubbed)
                .map_err(|e| CliError::internal(format!("Cannot serialize configuration: {e}")))?;
            prune_empty_toml(&mut value);
            toml::to_string_pretty(&value)
                .map_err(|e| CliError::internal(format!("Cannot serialize configuration: {e}")))?
        }
        ConfigExportFormat::Json => {
            let mut value = serde_json::to_value(&scrubbed)
                .map_err(|e| CliError::internal(format!("Cannot serialize configuration: {e}")))?;
            prune_empty_json(&mut value);
            serde_json::to_string_pretty(&value)
                .map_err(|e| CliError::internal(format!("Cannot serialize configuration: {e}")))?
        }
    };
    if !text.ends_with('\n') {
        text.push('\n');
    }
    Ok(text)
}

fn prune_empty_toml(value: &mut toml::Value) -> bool {
    match value {
        toml::Value::Table(map) => {
            map.retain(|_, v| !prune_empty_toml(v));
            map.is_empty()
        }
        toml::Value::Array(items) => {
            items.retain_mut(|item| !prune_empty_toml(item));
            items.is_empty()
        }
        _ => false,
    }
}

fn prune_empty_json(value: &mut serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => true,
        serde_json::Value::Object(map) => {
            map.retain(|_, v| !prune_empty_json(v));
            map.is_empty()
        }
        serde_json::Value::Array(items) => {
            items.retain_mut(|item| !prune_empty_json(item));
            items.is_empty()
        }
        _ => false,
    }
}

pub(crate) fn write_exported_file(path: &Path, text: &str) -> exn::Result<(), CliError> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| {
            CliError::invalid_arg(format!(
                "Cannot create parent directory '{}': {e}",
                parent.display()
            ))
        })?;
    }
    std::fs::write(path, text).map_err(|e| {
        CliError::invalid_arg(format!(
            "Cannot write exported configuration to '{}': {e}",
            path.display()
        ))
    })?;
    Ok(())
}

fn apply_env_overrides(
    cfg: &mut ServerConfigFile,
    include_server: bool,
) -> exn::Result<(), CliError> {
    if let Some(catalog) = non_empty_env("GOOSE_CATALOG") {
        if include_server {
            cfg.server.catalog = Some(catalog);
        } else {
            cfg.client.catalog = Some(catalog);
        }
    }
    if let Some(workspace) = non_empty_env("GOOSE_WORKSPACE") {
        if include_server {
            cfg.server.workspace = Some(workspace);
        } else {
            cfg.client.workspace = Some(workspace);
        }
    }
    if !include_server {
        if let Some(connect) = non_empty_env("GOOSE_CONNECT") {
            cfg.client.connect = Some(connect);
        }
        if let Some(format) = non_empty_env("GOOSE_FORMAT") {
            cfg.client.format = Some(crate::cli::OutputFormat::parse(&format)?);
        }
        if non_empty_env("GOOSE_TIMING").is_some() {
            cfg.output.timing = Some(resolve_bool_env(false, "GOOSE_TIMING", false)?);
        }
    }
    if let Some(threads) = parse_env_usize("GOOSE_THREADS")? {
        cfg.execution.threads = Some(threads);
    }
    if let Some(memory) = parse_env_size("GOOSE_MEMORY_LIMIT")? {
        cfg.execution.memory_limit = Some(memory);
    }
    if let Some(scratch) = non_empty_env("GOOSE_SCRATCH_DIR") {
        if include_server {
            cfg.server.scratch_dir = Some(PathBuf::from(scratch));
        } else {
            cfg.client.scratch_dir = Some(PathBuf::from(scratch));
        }
    }
    if let Some(cache_dir) = non_empty_env("GOOSE_CACHE_DIR") {
        cfg.cache.cache_dir = Some(PathBuf::from(cache_dir));
    }
    if let Some(cache_disk) = parse_env_size("GOOSE_CACHE_DISK")? {
        cfg.cache.cache_disk = Some(cache_disk);
    }
    if let Some(cache_mem) = parse_env_size("GOOSE_CACHE_MEMORY")? {
        cfg.cache.cache_memory = Some(cache_mem);
    }
    if include_server {
        if non_empty_env("GOOSE_ALLOW_LOCAL_PATHS").is_some() {
            cfg.server.allow_local_paths = Some(resolve_allow_local_paths(false, false)?);
        }
        if non_empty_env("GOOSE_READ_ONLY").is_some() {
            cfg.server.read_only = Some(resolve_bool_env(false, "GOOSE_READ_ONLY", false)?);
        }
        if let Some(http) = non_empty_env("GOOSE_HTTP_ADDR") {
            cfg.server.http = Some(http);
        }
        if let Some(timeout) = parse_env_duration_secs("GOOSE_DEFAULT_TIMEOUT")? {
            cfg.server.default_timeout = Some(timeout);
        }
        if let Some(max_scan) = parse_env_size("GOOSE_DEFAULT_MAX_SCAN")? {
            cfg.server.default_max_scan = Some(max_scan);
        }
    }
    Ok(())
}

fn redact_uri_preserving_azure(uri: &str) -> String {
    let lower = uri.to_ascii_lowercase();
    let is_azure = lower.starts_with("az://")
        || lower.starts_with("azblob://")
        || lower.starts_with("abfs://")
        || lower.starts_with("abfss://");
    if is_azure && let Some((_, rest)) = uri.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        if !authority.contains(':') {
            return uri.split(['?', '#']).next().unwrap_or(uri).to_owned();
        }
    }
    goose_io::redact_uri(uri)
}

fn redact_config(src: &ServerConfigFile) -> ServerConfigFile {
    let mut out = src.clone();
    // Clear every inline credential unconditionally (in addition to `#[serde(skip_serializing)]`).
    out.auth.token = None;
    out.auth.hmac_secret = None;
    out.auth.tokens.clear();
    let scrub_opt = |field: &mut Option<String>| {
        if let Some(uri) = field.as_mut() {
            *uri = redact_uri_preserving_azure(uri);
        }
    };
    scrub_opt(&mut out.auth.oidc_jwks_uri);
    scrub_opt(&mut out.auth.oidc_issuer);
    scrub_opt(&mut out.auth.hmac_issuer);
    scrub_opt(&mut out.client.catalog);
    scrub_opt(&mut out.client.workspace);
    scrub_opt(&mut out.client.connect);
    for conn in out.connection.values_mut() {
        conn.endpoint = redact_uri_preserving_azure(&conn.endpoint);
    }
    scrub_opt(&mut out.server.catalog);
    scrub_opt(&mut out.server.workspace);
    scrub_opt(&mut out.server.shuffle_uri);
    scrub_opt(&mut out.server.remote_spill_uri);
    scrub_opt(&mut out.server.state_uri);
    for origin in &mut out.server.cors_allow_origins {
        *origin = redact_uri_preserving_azure(origin);
    }
    for grant in &mut out.server.grants {
        if let Some((mode, target)) = grant.split_once(':') {
            *grant = format!("{mode}:{}", redact_uri_preserving_azure(target));
        }
    }
    out
}
