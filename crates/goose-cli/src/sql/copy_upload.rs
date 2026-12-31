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

//! `--input` parsing and local/remote upload staging for `goose sql`.

use std::collections::BTreeMap;
use std::io;

use crate::client;
use crate::error::CliError;

/// Source target bound to a CLI `--input ALIAS=...`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InputTarget {
    /// Local file path, directory path, `-` (stdin), or unexpanded local job reference.
    LocalSource(String),
    /// Validated job result ID.
    JobId(String),
    /// Upload staged on a coordinator via `POST /api/v1/uploads` with verified SHA-256 digest.
    StagedUpload { upload_id: String, sha256: String },
}

/// Ordered alias-to-target bindings for `goose sql`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InputBindings {
    entries: BTreeMap<String, InputTarget>,
}

impl InputBindings {
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn local_sources_mut(&mut self) -> impl Iterator<Item = &mut String> {
        self.entries.values_mut().filter_map(|target| match target {
            InputTarget::LocalSource(path) => Some(path),
            InputTarget::JobId(_) | InputTarget::StagedUpload { .. } => None,
        })
    }

    pub(crate) fn staged_upload_ids(&self) -> impl Iterator<Item = &str> {
        self.entries.values().filter_map(|target| match target {
            InputTarget::StagedUpload { upload_id, .. } => Some(upload_id.as_str()),
            InputTarget::LocalSource(_) | InputTarget::JobId(_) => None,
        })
    }

    pub(crate) fn has_staged_uploads(&self) -> bool {
        self.staged_upload_ids().next().is_some()
    }

    pub(crate) fn into_entries(self) -> impl Iterator<Item = (String, InputTarget)> {
        self.entries.into_iter()
    }

    pub(crate) fn to_wire_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::with_capacity(self.entries.len());
        for (alias, target) in &self.entries {
            let value = match target {
                InputTarget::LocalSource(path) => path.clone(),
                InputTarget::JobId(job_id) => job_id.clone(),
                InputTarget::StagedUpload { upload_id, .. } => format!("upload:{upload_id}"),
            };
            map.insert(alias.clone(), serde_json::Value::String(value));
        }
        serde_json::Value::Object(map)
    }
}

pub(crate) fn input_format(path: &str) -> exn::Result<&'static str, CliError> {
    if path == "-" {
        return Ok("csv");
    }
    if let Some(name) = crate::dataset::format_name(path)
        && matches!(name, "csv" | "tsv" | "json" | "jsonl" | "parquet" | "goose")
    {
        return Ok(name);
    }
    Err(CliError::invalid_arg(
        "Unsupported input format. Expected a .parquet, .csv, .tsv, .json, .jsonl, or .goose file",
    )
    .into())
}

pub(crate) fn input_file(path: &str) -> exn::Result<std::fs::File, CliError> {
    let file = if path == "-" {
        #[cfg(unix)]
        {
            use std::os::fd::AsFd;
            io::stdin()
                .as_fd()
                .try_clone_to_owned()
                .map(std::fs::File::from)
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsHandle;
            io::stdin()
                .as_handle()
                .try_clone_to_owned()
                .map(std::fs::File::from)
        }
    } else {
        std::fs::File::open(path)
    };
    file.map_err(|e| CliError::invalid_arg(format!("Cannot read input {path}: {e}")).into())
}

pub(crate) async fn release(
    remote: &client::Remote,
    inputs: &InputBindings,
    coordinator: Option<&str>,
) {
    for id in inputs.staged_upload_ids() {
        let _ = remote
            .call_on(
                reqwest::Method::DELETE,
                &format!("/api/v1/uploads/{id}"),
                None,
                coordinator,
            )
            .await;
    }
}

pub(crate) async fn stage(
    remote: &client::Remote,
    inputs: &mut InputBindings,
    coordinator: &mut Option<String>,
) -> exn::Result<(), CliError> {
    for target in inputs.entries.values_mut() {
        let InputTarget::LocalSource(path) = target else {
            continue;
        };
        if path != "-" && !std::path::Path::new(path).is_file() {
            continue;
        }
        let fmt = input_format(path)?;
        let (id, owner, sha256) = remote
            .upload(input_file(path)?, fmt, coordinator.as_deref())
            .await?;
        *coordinator = Some(owner);
        *target = InputTarget::StagedUpload {
            upload_id: id,
            sha256,
        };
    }
    Ok(())
}

/// Derives a deterministic `idempotency_key` for a Phase 2 commit job referencing staged uploads,
/// combining the SQL text, statement index, upload IDs, and verified SHA-256 content digests.
pub(crate) fn upload_commit_idempotency_key(
    sql: &str,
    inputs: &InputBindings,
    statement_index: usize,
) -> Option<String> {
    if !inputs.has_staged_uploads() {
        return None;
    }
    let mut hasher = goose_control::StreamingSha256::new();
    hasher.update(b"goose-upload-commit-v1\0");
    hasher.update(&(statement_index as u64).to_le_bytes());
    hasher.update(b"\0");
    hasher.update(sql.as_bytes());
    for (alias, target) in &inputs.entries {
        hasher.update(b"\0");
        hasher.update(alias.as_bytes());
        hasher.update(b"=");
        match target {
            InputTarget::LocalSource(path) => hasher.update(path.as_bytes()),
            InputTarget::JobId(job_id) => hasher.update(job_id.as_bytes()),
            InputTarget::StagedUpload { upload_id, sha256 } => {
                hasher.update(b"upload:");
                hasher.update(upload_id.as_bytes());
                hasher.update(b":");
                hasher.update(sha256.as_bytes());
            }
        }
    }
    Some(format!("upl-{}", &hasher.finalize_hex()[..32]))
}

pub(crate) fn parse_inputs(
    ctx: &goose_ir::GlobalContext,
    raw: &[String],
    remote: bool,
) -> exn::Result<InputBindings, CliError> {
    let mut bindings = InputBindings::default();
    for entry in raw {
        let Some((alias, id_str)) = entry.split_once('=') else {
            exn::bail!(CliError::invalid_arg("Expected --input ALIAS=FILE_OR_ID"));
        };
        if !crate::drilldown::identifier(alias) || id_str.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Expected --input ALIAS=FILE_OR_ID with an SQL identifier"
            ));
        }
        let local = id_str == "-" || std::path::Path::new(id_str).is_file();
        let id_str = if remote && !local && crate::job_ref::JobSpec::is_reference_syntax(id_str) {
            crate::job_ref::lookup(ctx, id_str)?.job_id
        } else {
            id_str.to_owned()
        };
        if remote && !local && !goose_control::jobs::is_valid_job_id(&id_str) {
            exn::bail!(CliError::invalid_arg("Invalid --input job ID"));
        }
        let target = if !local && goose_control::jobs::is_valid_job_id(&id_str) {
            InputTarget::JobId(id_str)
        } else {
            InputTarget::LocalSource(id_str)
        };
        if bindings
            .entries
            .insert(alias.to_ascii_lowercase(), target)
            .is_some()
        {
            exn::bail!(CliError::invalid_arg(format!(
                "Duplicate --input alias '{alias}'"
            )));
        }
    }
    Ok(bindings)
}
