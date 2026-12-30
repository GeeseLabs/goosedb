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

//! `--input` parsing and local/remote upload staging for `goose sql` and `goose copy`.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::AtomicBool;

use crate::cli::CopyFormat;
use crate::client;
use crate::error::CliError;
use crate::repl;

/// Source target bound to a CLI `--input ALIAS=...` or staged copy/inspect/diff upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InputTarget {
    /// Local file path, directory path, `-` (stdin), or unexpanded local job reference.
    LocalSource(String),
    /// Validated job result ID.
    JobId(String),
    /// Upload staged on a coordinator via `POST /api/v1/uploads` with verified SHA-256 digest.
    StagedUpload { upload_id: String, sha256: String },
}

/// Ordered alias-to-target bindings for `goose sql`, `goose copy`, `goose inspect`, and `goose
/// diff`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InputBindings {
    entries: BTreeMap<String, InputTarget>,
}

impl InputBindings {
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn insert_local(&mut self, alias: impl Into<String>, path: impl Into<String>) {
        self.entries
            .insert(alias.into(), InputTarget::LocalSource(path.into()));
    }

    pub(crate) fn get_local(&self, alias: &str) -> Option<&str> {
        match self.entries.get(alias)? {
            InputTarget::LocalSource(path) => Some(path.as_str()),
            InputTarget::JobId(_) | InputTarget::StagedUpload { .. } => None,
        }
    }

    pub(crate) fn remove_local(&mut self, alias: &str) -> Option<String> {
        if !matches!(self.entries.get(alias), Some(InputTarget::LocalSource(_))) {
            return None;
        }
        match self.entries.remove(alias) {
            Some(InputTarget::LocalSource(path)) => Some(path),
            _ => None,
        }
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

pub(crate) async fn describe_remote_column_types(
    remote: &mut client::Remote,
    quoted_target: &str,
) -> exn::Result<BTreeMap<String, goose_ir::DataType>, CliError> {
    let cancel = AtomicBool::new(false);
    let saved_key = remote.take_idempotency_key();
    let outcome = remote
        .execute_structured(
            &format!("DESCRIBE {quoted_target}"),
            &cancel,
            &mut |_, _, _| {},
        )
        .await;
    remote.set_idempotency_key(saved_key);
    let client::RemoteStructuredOutcome::Output(output) = outcome? else {
        exn::bail!(CliError::invalid_arg(format!(
            "Cannot inspect target table schema for {quoted_target} before --append"
        )));
    };
    let mut column_types = BTreeMap::new();
    for batch in &output.batches {
        for row in 0..batch.num_rows {
            let values = batch.get_row(row);
            if let [
                goose_ir::ScalarValue::Utf8(name),
                goose_ir::ScalarValue::Utf8(ty),
                ..,
            ] = values.as_slice()
                && let Ok(dt) = goose_io::TextScanOptions::parse_column_type(ty)
            {
                column_types.insert(name.clone(), dt);
            }
        }
    }
    Ok(column_types)
}

pub(crate) fn stage_typed_csv_as_parquet(
    source_path: &str,
    format: CopyFormat,
    column_types: BTreeMap<String, goose_ir::DataType>,
) -> exn::Result<(tempfile::NamedTempFile, Option<tempfile::NamedTempFile>), CliError> {
    use goose_io::TableSource as _;

    let text_format = format.text_format().unwrap_or(goose_io::TextFormat::Csv);
    let mut stdin_tmp = None;
    let csv_path = if source_path == "-" {
        let mut file = tempfile::Builder::new()
            .prefix(".goose-stage-")
            .suffix(&format!(".{}", format.as_str()))
            .tempfile()
            .map_err(repl::output_error)?;
        std::io::copy(&mut input_file(source_path)?, &mut file).map_err(repl::output_error)?;
        let path = file.path().to_string_lossy().into_owned();
        stdin_tmp = Some(file);
        path
    } else {
        source_path.to_owned()
    };
    let options = goose_io::TextScanOptions {
        column_types,
        allow_unmatched_column_types: true,
        ..Default::default()
    };
    let source = goose_io::TextTableSource::open_locations_with_options(
        "__goose_upload",
        vec![csv_path],
        Some(text_format),
        options,
        Default::default(),
    )
    .map_err(CliError::from_io)?;
    let parquet_tmp = tempfile::Builder::new()
        .prefix(".goose-stage-")
        .suffix(".parquet")
        .tempfile()
        .map_err(repl::output_error)?;
    let schema = source.schema();
    let mut writer = goose_io::StreamingParquetWriter::new(parquet_tmp.path(), schema, 65_536)
        .map_err(CliError::from_io)?;
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 65_536))
        .map_err(CliError::from_io)?;
    for morsel in &morsels {
        for batch in source
            .read_morsel(morsel, 65_536)
            .map_err(CliError::from_io)?
        {
            writer.write_batch(&batch).map_err(CliError::from_io)?;
        }
    }
    writer.finish().map_err(CliError::from_io)?;
    Ok((parquet_tmp, stdin_tmp))
}

pub(crate) fn input_format(
    path: &str,
    explicit: Option<CopyFormat>,
) -> exn::Result<CopyFormat, CliError> {
    if let Some(fmt) = explicit {
        return Ok(fmt);
    }
    if path == "-" {
        return Ok(CopyFormat::Csv);
    }
    if let Some(name) = crate::dataset::format_name(path)
        && let Some(fmt) = CopyFormat::from_format_name(name)
    {
        return Ok(fmt);
    }
    Err(CliError::invalid_arg(
        "Unsupported input format. Specify --from-format parquet, csv, tsv, json, jsonl, or goose",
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
    format: Option<CopyFormat>,
) -> exn::Result<(), CliError> {
    for target in inputs.entries.values_mut() {
        let InputTarget::LocalSource(path) = target else {
            continue;
        };
        if format.is_none() && path != "-" && !std::path::Path::new(path).is_file() {
            continue;
        }
        let fmt = input_format(path, format)?;
        let (id, owner, sha256) = remote
            .upload(input_file(path)?, fmt.as_str(), coordinator.as_deref())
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
    allow_dir_inputs: bool,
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
        let local = id_str == "-"
            || std::path::Path::new(id_str).is_file()
            || (allow_dir_inputs && std::path::Path::new(id_str).is_dir());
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
