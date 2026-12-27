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

use crate::client;
use crate::error::CliError;
use crate::repl;

pub(super) type Inputs = BTreeMap<String, String>;

pub(super) async fn describe_remote_column_types(
    remote: &mut client::Remote,
    quoted_target: &str,
) -> BTreeMap<String, goose_ir::DataType> {
    let cancel = AtomicBool::new(false);
    let mut column_types = BTreeMap::new();
    let Ok(client::RemoteStructuredOutcome::Output(output)) = remote
        .execute_structured(
            &format!("DESCRIBE {quoted_target}"),
            &cancel,
            &mut |_, _, _| {},
        )
        .await
    else {
        return column_types;
    };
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
    column_types
}

pub(super) fn stage_typed_csv_as_parquet(
    source_path: &str,
    format: &str,
    column_types: BTreeMap<String, goose_ir::DataType>,
) -> exn::Result<(tempfile::NamedTempFile, Option<tempfile::NamedTempFile>), CliError> {
    use goose_io::TableSource as _;

    let text_format = match format {
        "tsv" => goose_io::TextFormat::Tsv,
        _ => goose_io::TextFormat::Csv,
    };
    let mut stdin_tmp = None;
    let csv_path = if source_path == "-" {
        let mut file = tempfile::Builder::new()
            .suffix(&format!(".{format}"))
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

pub(crate) fn input_format(path: &str, explicit: Option<&str>) -> exn::Result<String, CliError> {
    let ext = explicit
        .or_else(|| {
            let lower = path.to_ascii_lowercase();
            let clean = lower
                .strip_suffix(".gz")
                .or_else(|| lower.strip_suffix(".zst"))
                .unwrap_or(&lower);
            std::path::Path::new(clean).extension()?.to_str()?;
            let raw_clean = if lower.ends_with(".gz") {
                &path[..path.len() - 3]
            } else if lower.ends_with(".zst") {
                &path[..path.len() - 4]
            } else {
                path
            };
            std::path::Path::new(raw_clean).extension()?.to_str()
        })
        .unwrap_or(if path == "-" { "csv" } else { "" })
        .to_ascii_lowercase();
    if !matches!(
        ext.as_str(),
        "parquet" | "pq" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose"
    ) {
        exn::bail!(CliError::invalid_arg(
            "Unsupported input format. Specify --from-format parquet, csv, tsv, json, jsonl, or goose"
        ));
    }
    Ok(if ext == "pq" {
        "parquet".to_owned()
    } else {
        ext
    })
}

pub(super) fn input_file(path: &str) -> exn::Result<std::fs::File, CliError> {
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

pub(super) async fn release(remote: &client::Remote, inputs: &Inputs, coordinator: Option<&str>) {
    for id in inputs.values().filter_map(|s| s.strip_prefix("upload:")) {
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

pub(super) async fn stage(
    remote: &client::Remote,
    inputs: &mut Inputs,
    coordinator: &mut Option<String>,
    format: Option<&str>,
) -> exn::Result<BTreeMap<String, String>, CliError> {
    let mut digests = BTreeMap::new();
    for (alias, path) in inputs.iter_mut() {
        if format.is_none() && path != "-" && !std::path::Path::new(path).is_file() {
            continue;
        }
        let fmt = input_format(path, format)?;
        let (id, owner, sha256) = remote
            .upload(input_file(path)?, &fmt, coordinator.as_deref())
            .await?;
        *coordinator = Some(owner);
        *path = format!("upload:{id}");
        digests.insert(alias.clone(), sha256);
    }
    Ok(digests)
}

/// Derives a deterministic `idempotency_key` for a Phase 2 commit job referencing staged uploads,
/// combining the SQL text, statement index, upload IDs, and verified SHA-256 content digests.
pub(super) fn upload_commit_idempotency_key(
    sql: &str,
    inputs: &Inputs,
    upload_digests: &BTreeMap<String, String>,
    statement_index: usize,
) -> Option<String> {
    if upload_digests.is_empty() {
        return None;
    }
    let mut hasher = goose_control::StreamingSha256::new();
    hasher.update(b"goose-upload-commit-v1\0");
    hasher.update(&(statement_index as u64).to_le_bytes());
    hasher.update(b"\0");
    hasher.update(sql.as_bytes());
    for (alias, value) in inputs {
        hasher.update(b"\0");
        hasher.update(alias.as_bytes());
        hasher.update(b"=");
        hasher.update(value.as_bytes());
        if let Some(sha256) = upload_digests.get(alias) {
            hasher.update(b":");
            hasher.update(sha256.as_bytes());
        }
    }
    Some(format!("upl-{}", &hasher.finalize_hex()[..32]))
}

pub(super) fn parse_inputs(raw: &[String], remote: bool) -> exn::Result<Inputs, CliError> {
    let mut map = BTreeMap::new();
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
            crate::job_ref::lookup(id_str)?.job_id
        } else {
            id_str.to_owned()
        };
        if remote && !local && !goose_control::jobs::is_valid_job_id(&id_str) {
            exn::bail!(CliError::invalid_arg("Invalid --input job ID"));
        }
        if map.insert(alias.to_ascii_lowercase(), id_str).is_some() {
            exn::bail!(CliError::invalid_arg(format!(
                "Duplicate --input alias '{alias}'"
            )));
        }
    }
    Ok(map)
}
