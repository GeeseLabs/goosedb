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

//! Local and remote Iceberg metadata file discovery and version selection.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_iceberg_spec::SpecError;
pub(crate) use goose_iceberg_spec::child_mapping_key;
pub(crate) use goose_iceberg_spec::discovery::is_metadata_marker;
pub(crate) use goose_iceberg_spec::discovery::parse_catalog_staged_metadata_version as catalog_metadata_version;
pub use goose_iceberg_spec::discovery::parse_metadata_filename_version;
pub(crate) use goose_iceberg_spec::discovery::physical_metadata_version;

use crate::IoError;
use crate::iceberg::metadata::IcebergTableMetadata;

enum SelectMetadataErr {
    Spec(SpecError),
    Io(exn::Exn<IoError>),
}

impl From<SpecError> for SelectMetadataErr {
    fn from(err: SpecError) -> Self {
        Self::Spec(err)
    }
}

impl From<exn::Exn<IoError>> for SelectMetadataErr {
    fn from(err: exn::Exn<IoError>) -> Self {
        Self::Io(err)
    }
}

impl SelectMetadataErr {
    fn into_io(self) -> exn::Exn<IoError> {
        match self {
            Self::Spec(err) => IoError::data_corruption(err.to_string()).into(),
            Self::Io(err) => err,
        }
    }
}

/// Returns `true` if `dir` looks like a local Apache Iceberg table directory
/// (contains `metadata/version-hint.text` or any `metadata/*.metadata.json` file).
pub fn is_iceberg_table_dir(dir: &Path) -> bool {
    try_is_iceberg_table_dir(dir).unwrap_or(false)
}

pub fn try_is_iceberg_table_dir(dir: &Path) -> exn::Result<bool, IoError> {
    let meta_dir = dir.join("metadata");
    let entries = match crate::local_io::read_dir(&meta_dir) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(false);
        }
        Err(error) => return Err(crate::local_access_error(&meta_dir, error).into()),
    };
    for entry in entries {
        let entry = entry.map_err(|error| crate::local_access_error(&meta_dir, error))?;
        if entry.file_name().to_str().is_some_and(is_metadata_marker) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn select_metadata_file(
    names: impl Iterator<Item = String>,
    hint: Option<&str>,
    hint_path: &str,
    exists: impl Fn(&str) -> exn::Result<bool, IoError>,
    timestamp: impl Fn(&str) -> exn::Result<i64, IoError>,
) -> exn::Result<Option<(u64, String)>, IoError> {
    goose_iceberg_spec::discovery::select_metadata_file::<SelectMetadataErr, _, _, _>(
        names,
        hint,
        hint_path,
        |name| exists(name).map_err(SelectMetadataErr::Io),
        |name| timestamp(name).map_err(SelectMetadataErr::Io),
    )
    .map_err(SelectMetadataErr::into_io)
}

fn check_local_read_policy(
    policy: &crate::LocationPolicy,
    path: &Path,
) -> exn::Result<(), IoError> {
    let Some(text) = path.to_str() else {
        exn::bail!(IoError::access_denied(
            "Non-UTF-8 local path cannot be verified against location policy"
        ));
    };
    policy.check_concrete_read_path(text)
}

pub(crate) fn local_metadata_names(
    meta_dir: &Path,
    policy: &crate::LocationPolicy,
) -> exn::Result<Vec<String>, IoError> {
    check_local_read_policy(policy, meta_dir)?;
    let entries = match crate::local_io::read_dir(meta_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => exn::bail!(IoError::internal(format!(
            "Failed to list {}: {e}",
            meta_dir.display()
        ))),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| IoError::internal(e.to_string()))?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !name.ends_with(".metadata.json") {
            continue;
        }
        let path = entry.path();
        check_local_read_policy(policy, &path)?;
        let is_file = match entry.file_type() {
            Ok(ft) if ft.is_file() => true,
            Ok(ft) if ft.is_symlink() => path.is_file(),
            Ok(_) => false,
            Err(_) => path.is_file(),
        };
        if is_file {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

pub(crate) fn remote_metadata_names(
    store: &crate::OpenDalObjectStore,
    prefix: &str,
) -> exn::Result<Vec<String>, IoError> {
    let entries = {
        let host = Arc::clone(&store.host);
        let store = store.clone();
        let prefix = prefix.to_owned();
        match crate::object_store::run_io_on(&host, async move {
            store.list_entries(&prefix, false).await
        }) {
            Ok(entries) => entries,
            Err(e)
                if e.code == goose_ir::ErrorCode::TableNotFound
                    && !crate::is_missing_bucket_or_container(&e) =>
            {
                Vec::new()
            }
            Err(e) => return Err(e),
        }
    };
    let names: Vec<String> = entries
        .into_iter()
        .filter(|e| !e.is_dir)
        .filter_map(|e| e.uri.rsplit('/').next().map(str::to_owned))
        .collect();
    Ok(names)
}

pub(crate) fn discover_local_metadata(
    meta_dir: &Path,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    // Catalog probes and writers need to distinguish an absent standalone commit.
    discover_local_metadata_impl(meta_dir, &crate::LocationPolicy::default(), false)
}

pub(crate) fn discover_local_metadata_checked(
    meta_dir: &Path,
    policy: &crate::LocationPolicy,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    discover_local_metadata_impl(meta_dir, policy, true)
}

fn discover_local_metadata_impl(
    meta_dir: &Path,
    policy: &crate::LocationPolicy,
    standalone_read: bool,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    let names = local_metadata_names(meta_dir, policy)?;
    let hint_path = meta_dir.join("version-hint.text");
    let hint = match std::fs::symlink_metadata(&hint_path) {
        Ok(_) => {
            check_local_read_policy(policy, &hint_path)?;
            match crate::local_io::AdmittedFile::open(&hint_path).and_then(|mut file| {
                let mut hint = String::new();
                std::io::Read::read_to_string(&mut file, &mut hint)?;
                Ok(hint)
            }) {
                Ok(hint) => Some(hint),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => exn::bail!(IoError::data_corruption(format!(
                    "Failed to read Iceberg version hint {}: {e}",
                    hint_path.display()
                ))),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => exn::bail!(IoError::data_corruption(format!(
            "Failed to inspect Iceberg version hint {}: {e}",
            hint_path.display()
        ))),
    };
    let managed = standalone_read
        && hint.is_none()
        && names.iter().any(|name| {
            catalog_metadata_version(name).is_some()
                || name
                    .strip_prefix('v')
                    .and_then(|s| s.strip_suffix(".metadata.json"))
                    .and_then(|s| s.split_once('-'))
                    .is_some_and(|(version, id)| version.parse::<u64>().is_ok() && !id.is_empty())
        });
    let selected = select_metadata_file(
        names.into_iter(),
        hint.as_deref(),
        &hint_path.to_string_lossy(),
        |name| Ok(meta_dir.join(name).is_file()),
        |name| Ok(IcebergTableMetadata::load_from_file(&meta_dir.join(name))?.last_updated_ms),
    )?;
    if selected.is_none() && managed {
        exn::bail!(IoError::invalid_sql(
            "Found catalog-managed Iceberg metadata (vNNNNN-*.metadata.json) without version-hint.text. Query <catalog>.<namespace>.<table> or pass the explicit path to a committed metadata JSON file"
        ));
    }
    if selected.is_none() && hint.is_some() {
        exn::bail!(IoError::data_corruption(format!(
            "Iceberg version hint has no matching metadata in {}",
            meta_dir.display()
        )));
    }
    Ok(selected.map(|(ver, name)| (ver, meta_dir.join(name))))
}

pub fn find_latest_metadata_file_with_version(
    meta_dir: &Path,
) -> exn::Result<(u64, PathBuf), IoError> {
    discover_local_metadata_checked(meta_dir, &crate::LocationPolicy::default())?.ok_or_else(|| {
        exn::Exn::new(IoError::data_corruption(format!(
            "No Iceberg *.metadata.json found in {}",
            meta_dir.display()
        )))
    })
}

/// Reads an explicit metadata object exactly, or discovers the current metadata at a table root.
pub fn find_latest_metadata_location_in_store(
    store: &crate::OpenDalObjectStore,
    table_location: &str,
) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
    let trimmed = table_location.trim_end_matches('/');
    let read = |uri: &str| -> exn::Result<Option<_>, IoError> {
        let host = Arc::clone(&store.host);
        let store = store.clone();
        let uri = uri.to_owned();
        match crate::object_store::run_io_on(&host, async move { store.read_all(&uri).await }) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => Ok(None),
            Err(e) => Err(e),
        }
    };
    let parse = |bytes: &[u8], uri: &str| {
        let raw = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!(
                "Iceberg metadata {} is not UTF-8: {e}",
                crate::redact_uri(uri)
            ))
        })?;
        IcebergTableMetadata::parse_and_validate(raw, uri)
    };
    if trimmed.ends_with(".json") {
        let Some(bytes) = read(trimmed)? else {
            return Ok(None);
        };
        let ver = trimmed
            .rsplit('/')
            .next()
            .and_then(physical_metadata_version)
            .unwrap_or(1);
        return Ok(Some((ver, trimmed.to_owned(), parse(&bytes, trimmed)?)));
    }
    let prefix = format!("{trimmed}/metadata/");
    let names = remote_metadata_names(store, &prefix)?;
    // A catalog writer publishes a filename hint only after its commit succeeds.
    let versions: Vec<u64> = names
        .iter()
        .filter_map(|name| parse_metadata_filename_version(name))
        .collect();
    let highest = versions.iter().copied().max();
    let highest_ties = versions.iter().filter(|v| Some(**v) == highest).count();
    let hint_is_load_bearing = versions.is_empty()
        || highest_ties > 1
        || names
            .iter()
            .any(|name| catalog_metadata_version(name).is_some());
    let hint_path = format!("{prefix}version-hint.text");
    let hinted = if hint_is_load_bearing {
        read(&hint_path)?
    } else {
        None
    };
    let hint_path = crate::redact_uri(&hint_path);
    let hint = hinted
        .as_deref()
        .map(std::str::from_utf8)
        .transpose()
        .map_err(|e| {
            IoError::data_corruption(format!("Invalid Iceberg version hint {hint_path}: {e}"))
        })?;
    let load = |uri: &str| {
        let host = Arc::clone(&store.host);
        let store = store.clone();
        let uri_owned = uri.to_owned();
        let bytes =
            crate::object_store::run_io_on(&host, async move { store.read_all(&uri_owned).await })?;
        parse(&bytes, uri)
    };
    let selected = select_metadata_file(
        names.into_iter(),
        hint,
        &hint_path,
        |name| Ok(read(&format!("{prefix}{name}"))?.is_some()),
        |name| Ok(load(&format!("{prefix}{name}"))?.last_updated_ms),
    )?;
    let Some((ver, name)) = selected else {
        if hint.is_some() {
            exn::bail!(IoError::data_corruption(format!(
                "Iceberg version hint {hint_path} has no matching metadata"
            )));
        }
        return Ok(None);
    };
    let uri = format!("{prefix}{name}");
    let meta = load(&uri)?;
    Ok(Some((ver, uri, meta)))
}
