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

use super::IcebergTableMetadata;
use crate::IoError;

/// Child names are scoped to a parent field ID. The separator distinguishes them from root names.
pub(crate) fn child_mapping_key(parent: i32, name: &str) -> String {
    format!("\0{parent}/{name}")
}

pub(crate) fn is_metadata_marker(name: &str) -> bool {
    name == "version-hint.text" || name.ends_with(".metadata.json")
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

/// Parses an Iceberg metadata filename into its numeric metadata version.
/// Supports:
/// - `v1.metadata.json`, `v42.metadata.json` (Hadoop catalog / Goose)
/// - `00001-<uuid>.metadata.json`
/// - `1.metadata.json`
pub fn parse_metadata_filename_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".metadata.json")?;
    if let Some(rest) = stem.strip_prefix('v')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return rest.parse::<u64>().ok();
    }
    if !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit()) {
        return stem.parse::<u64>().ok();
    }
    if let Some((prefix, _suffix)) = stem.split_once('-')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b.is_ascii_digit())
    {
        return prefix.parse::<u64>().ok();
    }
    None
}

// Catalog metadata is staged before the conditional commit. Its version is
// eligible for directory discovery only when the winning commit names it.
pub(crate) fn catalog_metadata_version(name: &str) -> Option<u64> {
    let stem = name
        .strip_prefix("catalog-v")?
        .strip_suffix(".metadata.json")?;
    stem.split_once('-')?.0.parse().ok()
}

/// A staged catalog file reserves its number even before it becomes readable.
pub(crate) fn physical_metadata_version(name: &str) -> Option<u64> {
    parse_metadata_filename_version(name).or_else(|| catalog_metadata_version(name))
}

/// Select by numeric version first. A hint can identify a file within a version
/// or supply a candidate if the listing is empty.
fn select_metadata_file(
    names: impl Iterator<Item = String>,
    hint: Option<&str>,
    hint_path: &str,
    exists: impl Fn(&str) -> exn::Result<bool, IoError>,
    timestamp: impl Fn(&str) -> exn::Result<i64, IoError>,
) -> exn::Result<Option<(u64, String)>, IoError> {
    let mut hinted = Vec::new();
    if let Some(hint) = hint.map(str::trim) {
        if hint.contains(['/', '\\']) {
            exn::bail!(IoError::data_corruption(format!(
                "Iceberg metadata hint in {hint_path} must be a filename"
            )));
        }
        if hint.ends_with(".metadata.json") {
            hinted.push(hint.to_owned());
        } else if let Ok(version) = hint.strip_prefix('v').unwrap_or(hint).parse::<u64>() {
            hinted.push(format!("v{version}.metadata.json"));
            hinted.push(format!("{version}.metadata.json"));
        }
    }
    let mut candidates: Vec<_> = names
        .filter_map(|name| {
            let version = parse_metadata_filename_version(&name).or_else(|| {
                hinted
                    .contains(&name)
                    .then(|| catalog_metadata_version(&name).unwrap_or(0))
            })?;
            Some((version, name))
        })
        .collect();
    if candidates.is_empty() {
        for name in hinted {
            if exists(&name)? {
                return Ok(Some((physical_metadata_version(&name).unwrap_or(0), name)));
            }
        }
        return Ok(None);
    }
    let version = candidates.iter().map(|(v, _)| *v).max().unwrap();
    candidates.retain(|(v, _)| *v == version);
    for hint in hinted {
        if candidates.iter().any(|(_, name)| *name == hint) {
            return Ok(Some((version, hint)));
        }
    }
    if candidates.len() == 1 {
        return Ok(candidates.pop());
    }

    let mut latest = None;
    for (_, name) in candidates {
        let key = (timestamp(&name)?, name);
        if latest.as_ref().is_none_or(|prev| prev < &key) {
            latest = Some(key);
        }
    }
    Ok(latest.map(|(_, name)| (version, name)))
}

pub(crate) fn local_metadata_names(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
) -> exn::Result<Vec<String>, IoError> {
    policy.check_path(meta_dir)?;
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
        policy.check_path(&path)?;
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
        let store = store.clone();
        let prefix = prefix.to_owned();
        match crate::run_io(async move { store.list_entries(&prefix, false).await }) {
            Ok(entries) => entries,
            Err(e)
                if e.code == goose_ir::ErrorCode::TableNotFound
                    && !e.message.contains("NoSuchBucket")
                    && !e.message.contains("ContainerNotFound") =>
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
    discover_local_metadata_impl(meta_dir, &crate::LocalPathPolicy::Unrestricted, false)
}

pub(crate) fn discover_local_metadata_checked(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    discover_local_metadata_impl(meta_dir, policy, true)
}

fn discover_local_metadata_impl(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
    standalone_read: bool,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    let names = local_metadata_names(meta_dir, policy)?;
    let hint_path = meta_dir.join("version-hint.text");
    let hint = match crate::local_io::AdmittedFile::open(&hint_path).and_then(|mut file| {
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
    discover_local_metadata_checked(meta_dir, &crate::LocalPathPolicy::Unrestricted)?.ok_or_else(
        || {
            exn::Exn::new(IoError::data_corruption(format!(
                "No Iceberg *.metadata.json found in {}",
                meta_dir.display()
            )))
        },
    )
}

/// Reads an explicit metadata object exactly, or discovers the current metadata at a table root.
pub fn find_latest_metadata_location_in_store(
    store: &crate::OpenDalObjectStore,
    table_location: &str,
) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
    let trimmed = table_location.trim_end_matches('/');
    let read = |uri: &str| -> exn::Result<Option<_>, IoError> {
        let store = store.clone();
        let uri = uri.to_owned();
        match crate::run_io(async move { store.read_all(&uri).await }) {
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
        let store = store.clone();
        let uri_owned = uri.to_owned();
        let bytes = crate::run_io(async move { store.read_all(&uri_owned).await })?;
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
