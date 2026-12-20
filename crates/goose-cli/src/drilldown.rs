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

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use goose_io::SinkWriteMode;
use goose_io::workspace::ViewSpec;
use goose_io::workspace::WorkspaceSpec;
use serde_json::Value;

use crate::error::CliError;
use crate::evidence;
use crate::output::QueryOutput;

pub fn identifier(name: &str) -> bool {
    name.bytes()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub fn bind(script: &str, params: &[String]) -> exn::Result<String, CliError> {
    let mut values = BTreeMap::new();
    for param in params {
        let (key, raw) = param
            .split_once('=')
            .filter(|(key, _)| identifier(key))
            .ok_or_else(|| CliError::invalid_arg("Expected --param NAME=VALUE"))?;
        let value =
            serde_json::from_str::<Value>(raw).unwrap_or_else(|_| Value::String(raw.into()));
        if value.is_array() || value.is_object() {
            exn::bail!(CliError::invalid_arg("Expected a scalar --param value"));
        }
        evidence::check_text(key)
            .and_then(|_| evidence::check_value(&value))
            .map_err(|_| CliError::invalid_arg("Do not pass credentials as query parameters"))?;
        if values.insert(key.to_owned(), value).is_some() {
            exn::bail!(CliError::invalid_arg("Duplicate --param name"));
        }
    }
    goose_control::jobs::bind_params(script, &values).map_err(CliError::from_control)
}

pub fn prepare(dir: &Path) -> io::Result<PathBuf> {
    let dir = evidence::local_path(dir)?;
    if !dir.try_exists()? {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(&dir)?;
        }
        #[cfg(not(unix))]
        fs::DirBuilder::new().create(&dir)?;
    }
    if !dir.is_dir() {
        return Err(io::Error::other("Expected a local scratch directory"));
    }
    for child in ["cache", "cache/sql", "spill"] {
        if fs::symlink_metadata(dir.join(child)).is_ok_and(|m| m.is_symlink()) {
            return Err(io::Error::other("Symlink in scratch directory"));
        }
    }
    Ok(dir)
}

pub fn add_inputs(
    spec: &mut WorkspaceSpec,
    inputs: BTreeMap<String, String>,
    scratch: Option<&Path>,
) -> exn::Result<(), CliError> {
    for (alias, input) in inputs {
        if spec
            .views
            .keys()
            .chain(spec.tables.keys())
            .chain(spec.catalogs.keys())
            .any(|name| name.eq_ignore_ascii_case(&alias))
        {
            exn::bail!(CliError::invalid_arg(
                "Input alias conflicts with workspace"
            ));
        }
        let path = if goose_control::jobs::is_valid_job_id(&input) {
            let dir = scratch.ok_or_else(|| {
                CliError::invalid_arg("A local result ID requires --scratch-dir. For remote jobs select a coordinator.")
            })?;
            dir.join(format!("{input}.goose"))
        } else {
            PathBuf::from(input)
        };
        let path = evidence::local_path(&path)
            .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
        let name = path
            .to_str()
            .filter(|name| !goose_io::contains_glob(name) && path.is_file())
            .ok_or_else(|| CliError::invalid_arg("Expected a regular local input file"))?;
        let reader = crate::inspect::reader(&path)
            .ok_or_else(|| CliError::invalid_arg("Unsupported input format"))?;
        let file = name.replace('\'', "''");
        let source = format!("{reader}('{file}')");
        spec.views.insert(
            alias,
            ViewSpec {
                sql: format!("SELECT * FROM {source}"),
                description: None,
            },
        );
    }
    Ok(())
}

pub fn save(dir: &Path, sql: &str, result: &QueryOutput) -> io::Result<()> {
    if !goose_control::jobs::is_valid_job_id(&result.query_id) {
        return Err(io::Error::other("Invalid query ID"));
    }
    let dest = evidence::validate(&dir.join(format!("{}.goose", result.query_id)), sql)?;
    evidence::check_value(&result.metadata(result.total_rows, result.total_rows, false))?;
    for batch in &result.batches {
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            for cell in batch.get_row(i) {
                evidence::check_value(&goose_control::scalar_to_json(&cell))?;
            }
        }
    }
    let stage = evidence::staging_dir(dir, ".draft-")?;
    let file = stage.path().join("result.goose");
    goose_io::write_goose_file(
        &file,
        &result.schema,
        &result.batches,
        Default::default(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .map_err(|_| io::Error::other("Cannot write scratch result"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
    }
    fs::File::open(&file)?.sync_all()?;
    fs::hard_link(&file, dest)?;
    Ok(())
}
