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

//! Redacted configuration export for REPL `.config show` and `.config export`.
//!
//! Inline secrets (`auth.token`, `auth.tokens`, `auth.hmac_secret`) are never serialized and
//! every URI field (including OIDC/HMAC issuer & JWKS endpoints) is scrubbed via
//! `goose_io::redact_uri` so exported files can be checked into version control or passed
//! directly back to `--config`.

use std::path::Path;

use crate::config::ServerConfigFile;
use crate::error::CliError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConfigExportFormat {
    #[default]
    Toml,
    Json,
}

/// Scrubs inline credentials and URI secrets from `cfg`, prunes empty sections and arrays so
/// exported files compose safely across config layers, and serializes to TOML or JSON.
pub fn render_redacted_config(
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
