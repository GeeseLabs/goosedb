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

//! `goose copy` orchestration, `--input` parsing, and local/remote upload staging.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::AtomicBool;

use super::run_sql;
use crate::cli::SqlArgs;
use crate::client;
use crate::error::CliError;
use crate::repl;

pub(super) type Inputs = BTreeMap<String, String>;

pub(crate) async fn copy(args: crate::cli::CopyArgs) -> exn::Result<(), CliError> {
    if args.source != "-" && !std::path::Path::new(&args.source).is_file() {
        exn::bail!(CliError::invalid_arg(
            "Expected a local input file or - for stdin"
        ));
    }
    let target = &args.target;
    if target.split('.').count() > 3 || !target.split('.').all(crate::drilldown::identifier) {
        exn::bail!(CliError::invalid_arg(
            "Expected a table name with up to three identifier parts"
        ));
    }
    let quoted_target = target
        .split('.')
        .map(|part| format!(r#""{part}""#))
        .collect::<Vec<_>>()
        .join(".");
    let prefix = if args.append {
        format!("INSERT INTO {quoted_target} BY NAME")
    } else {
        let replace = if args.overwrite { " OR REPLACE" } else { "" };
        format!("CREATE{replace} TABLE {quoted_target} AS")
    };
    let format = input_format(&args.source, args.format.as_deref())?;
    let sql = SqlArgs {
        command: Some(format!("{prefix} SELECT * FROM __goose_upload")),
        inputs: vec![format!("__goose_upload={}", args.source)],
        options: crate::cli::SqlOptions {
            remote: args.remote,
            workspace: args.workspace,
            ..Default::default()
        },
        ..Default::default()
    };
    run_sql(
        sql,
        Some(&format),
        args.append.then_some(quoted_target.as_str()),
    )
    .await
}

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

pub(super) fn input_format(path: &str, explicit: Option<&str>) -> exn::Result<String, CliError> {
    let ext = explicit
        .or_else(|| std::path::Path::new(path).extension()?.to_str())
        .unwrap_or(if path == "-" { "csv" } else { "" })
        .to_ascii_lowercase();
    if !matches!(
        ext.as_str(),
        "parquet" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose"
    ) {
        exn::bail!(CliError::invalid_arg(
            "Unsupported input format. Specify --format parquet, csv, tsv, json, jsonl, ndjson or goose"
        ));
    }
    Ok(ext)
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
) -> exn::Result<(), CliError> {
    for path in inputs.values_mut() {
        if format.is_none() && path != "-" && !std::path::Path::new(path).is_file() {
            continue;
        }
        let fmt = input_format(path, format)?;
        let (id, owner) = remote
            .upload(input_file(path)?, &fmt, coordinator.as_deref())
            .await?;
        *coordinator = Some(owner);
        *path = format!("upload:{id}");
    }
    Ok(())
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
