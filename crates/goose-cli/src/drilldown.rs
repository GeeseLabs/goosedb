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
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use goose_io::SinkWriteMode;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::GlobalContext;
use serde_json::Value;

use crate::error::CliError;
use crate::internal_sql::RelationSource;
use crate::output::QueryOutput;

pub(crate) fn check_text(value: &str) -> io::Result<()> {
    let upper = value.to_ascii_uppercase();
    if !crate::repl::safe_to_echo_sql(value)
        || [
            "TOKEN",
            "SECRET",
            "CREDENTIAL",
            "API-KEY",
            "APIKEY",
            "PASSWORD",
            "PASSWD",
            "PRIVATE KEY",
            "ACCESS KEY",
            "ACCESSKEY",
            "AUTHORIZATION",
            "SIGNATURE=",
        ]
        .iter()
        .any(|key| upper.contains(key))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Refusing to export possible credentials",
        ));
    }
    Ok(())
}

pub(crate) fn check_value(value: &Value) -> io::Result<()> {
    match value {
        Value::String(s) => check_text(s),
        Value::Array(values) => values.iter().try_for_each(check_value),
        Value::Object(fields) => fields.iter().try_for_each(|(key, value)| {
            check_text(key)?;
            check_value(value)
        }),
        _ => Ok(()),
    }
}

pub(crate) fn local_path(host: &GlobalContext, path: &Path) -> io::Result<PathBuf> {
    if path.file_name().is_none()
        || path.components().any(|c| c == Component::ParentDir)
        || path.to_string_lossy().contains("://")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a local path without parent traversal",
        ));
    }
    // Strip a trailing slash or dot so metadata checks the final link itself.
    let dest: PathBuf = host.absolute_path(path)?.components().collect();
    let parent = dest.parent().ok_or(io::ErrorKind::InvalidInput)?;
    // Consult the host before creating even a temporary directory.
    if host.host_file_regular_status(parent)? || !parent.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected an existing parent directory",
        ));
    }
    for ancestor in parent.ancestors() {
        if !fs::symlink_metadata(ancestor)?.is_symlink() {
            continue;
        }
        if !system_alias(ancestor) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Symlink in local path",
            ));
        }
    }
    if fs::symlink_metadata(&dest).is_ok_and(|m| m.is_symlink()) {
        return Err(io::Error::other("Symlink in local path"));
    }
    Ok(dest)
}

/// macOS ships root-level aliases that resolve into `/private`; ordinary temp-dir
/// paths pass through them. Only those exact root-owned links are tolerated.
#[cfg(target_os = "macos")]
fn system_alias(link: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Some(target) = [
        ("/var", "private/var"),
        ("/tmp", "private/tmp"),
        ("/etc", "private/etc"),
    ]
    .iter()
    .find_map(|(alias, target)| (Path::new(alias) == link).then_some(*target)) else {
        return false;
    };
    let Ok(metadata) = fs::symlink_metadata(link) else {
        return false;
    };
    metadata.is_symlink()
        && metadata.uid() == 0
        && fs::read_link(link).is_ok_and(|destination| destination == Path::new(target))
}

#[cfg(not(target_os = "macos"))]
fn system_alias(_link: &Path) -> bool {
    false
}

fn validate_dest(ctx: &GlobalContext, path: &Path) -> io::Result<PathBuf> {
    let dest = local_path(ctx, path)?;
    match fs::symlink_metadata(&dest) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(dest),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "Destination already exists",
        )),
    }
}

fn staging_dir(parent: &Path, prefix: &str) -> io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    builder.tempdir_in(parent)
}

pub(crate) fn identifier(name: &str) -> bool {
    name.bytes()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub(crate) fn bind(script: &str, params: &[String]) -> exn::Result<String, CliError> {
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
        check_text(key)
            .and_then(|_| check_value(&value))
            .map_err(|_| CliError::invalid_arg("Do not pass credentials as query parameters"))?;
        if values.insert(key.to_owned(), value).is_some() {
            exn::bail!(CliError::invalid_arg("Duplicate --param name"));
        }
    }
    goose_control::jobs::bind_params(script, &values).map_err(CliError::from_control)
}

pub(crate) fn prepare(ctx: &GlobalContext, dir: &Path) -> io::Result<PathBuf> {
    let dir = local_path(ctx, dir)?;
    if !dir.try_exists()? {
        crate::platform::create_private_dir(&dir, false)?;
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

pub(crate) fn add_inputs(
    ctx: &GlobalContext,
    spec: &mut WorkspaceSpec,
    inputs: crate::sql::InputBindings,
    scratch: Option<&Path>,
) -> exn::Result<(), CliError> {
    for (alias, input) in inputs.into_entries() {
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
        let path = match input {
            crate::sql::InputTarget::JobId(job_id) => {
                let dir = scratch.ok_or_else(|| {
                    CliError::invalid_arg(
                        "A local result ID requires --scratch-dir. For remote jobs select a coordinator.",
                    )
                })?;
                dir.join(format!("{job_id}.goose"))
            }
            crate::sql::InputTarget::LocalSource(raw)
                if goose_control::jobs::is_valid_job_id(&raw) =>
            {
                let dir = scratch.ok_or_else(|| {
                    CliError::invalid_arg(
                        "A local result ID requires --scratch-dir. For remote jobs select a coordinator.",
                    )
                })?;
                dir.join(format!("{raw}.goose"))
            }
            crate::sql::InputTarget::LocalSource(raw) => PathBuf::from(raw),
            crate::sql::InputTarget::StagedUpload { .. } => {
                exn::bail!(CliError::internal(
                    "Staged remote upload cannot be bound into a local workspace",
                ));
            }
        };
        let path = local_path(ctx, &path)
            .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
        let name = path
            .to_str()
            .filter(|name| !goose_io::contains_glob(name) && path.is_file())
            .ok_or_else(|| CliError::invalid_arg("Expected a regular local input file"))?;
        let reader = crate::dataset::reader(name)
            .ok_or_else(|| CliError::invalid_arg("Unsupported input format"))?;
        let source = RelationSource::file(name, Some(reader));
        source.all().temp_view(&alias).bind(spec);
    }
    Ok(())
}

pub(crate) fn check_result(sql: &str, result: &QueryOutput) -> io::Result<()> {
    check_text(sql)?;
    check_value(&result.metadata(result.total_rows, result.total_rows, false))?;
    for batch in &result.batches {
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            for cell in batch.get_row(i) {
                check_value(&goose_control::scalar_to_json(&cell))?;
            }
        }
    }
    Ok(())
}

// Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
pub(crate) fn save(dir: &Path, result: &QueryOutput) -> io::Result<()> {
    save_in(GlobalContext::global(), dir, result)
}

pub(crate) fn save_in(ctx: &GlobalContext, dir: &Path, result: &QueryOutput) -> io::Result<()> {
    if !goose_control::jobs::is_valid_job_id(&result.query_id) {
        return Err(io::Error::other("Invalid query ID"));
    }
    let dest = validate_dest(ctx, &dir.join(format!("{}.goose", result.query_id)))?;
    let stage = staging_dir(dir, ".draft-")?;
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
    crate::platform::set_private_result_permissions(&file)?;
    fs::hard_link(&file, dest)?;
    Ok(())
}
