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

pub(crate) mod dataset {
    use std::collections::HashSet;
    use std::path::Path;

    use crate::IoError;
    use crate::TableSource;
    use crate::credentials::StorageCredentials;
    use crate::glob_hive::hidden_entry;
    use crate::local_access_error;
    use crate::sink::SinkWriteMode;
    use crate::sink::lock_sink_target;

    fn unowned() -> IoError {
        IoError::invalid_sql(
            "Cannot PURGE a directory without exclusive ownership of every dataset entry",
        )
    }

    fn storage_key(location: &str) -> exn::Result<String, IoError> {
        if crate::is_remote_uri(location) {
            return crate::canonicalize_remote_uri(location);
        }
        let path = crate::local_path_from_location(location)?;
        let path = path
            .canonicalize()
            .map_err(|e| local_access_error(&path, e))?;
        Ok(path
            .to_str()
            .ok_or_else(unowned)?
            .replace(std::path::MAIN_SEPARATOR, "/"))
    }

    fn native_component(name: &str) -> bool {
        let lower = name.to_ascii_lowercase();
        lower.ends_with(".goose") || lower.contains(".goose.") || lower.starts_with(".goose-")
    }

    /// The writer escapes embedded '=' characters and preserves empty values and dots.
    pub fn hive_partition(dir: &str) -> bool {
        dir.split_once('=').is_some_and(|(key, value)| {
            !key.is_empty() && !hidden_entry(dir) && !value.contains('=')
        })
    }

    // Empty datasets have no worker or driver. All other parts have both and
    // a sequence number padded to at least five decimal digits.
    fn writer_part(stem: &str) -> bool {
        let Some(part) = stem.strip_prefix("part-") else {
            return false;
        };
        let Some((run, shard)) = part.split_once("-w") else {
            return part
                .strip_suffix("-00000")
                .is_some_and(crate::sink::is_generated_run_id);
        };
        let Some((worker, rest)) = shard.split_once("-d") else {
            return false;
        };
        let Some((driver, seq)) = rest.split_once('-') else {
            return false;
        };
        let index = |s: &str| s.parse::<usize>().is_ok_and(|n| n.to_string() == s);
        crate::sink::is_generated_run_id(run)
            && index(worker)
            && index(driver)
            && seq.parse::<usize>().is_ok_and(|n| format!("{n:05}") == seq)
    }

    // Flat files are independently addressable tables. Only writer part names
    // provide evidence of ownership outside a partition directory.
    pub(crate) fn dataset_file(name: &str, partitioned: bool, extension: &str) -> bool {
        let Some((stem, ext)) = name.rsplit_once('.') else {
            return false;
        };
        if partitioned {
            matches_extension(ext, extension)
                && !stem.is_empty()
                && !hidden_entry(name)
                && (extension == "goose" || !native_component(name))
        } else {
            ext == extension && writer_part(stem)
        }
    }

    pub(crate) fn dataset_member(relative: &str, extension: &str) -> bool {
        match relative.rsplit_once('/') {
            Some((dirs, name)) => {
                dirs.split('/').all(hive_partition) && dataset_file(name, true, extension)
            }
            None => dataset_file(relative, false, extension),
        }
    }

    pub fn parquet_member(relative: &str) -> bool {
        dataset_member(relative, "parquet")
    }

    fn check_parquet_keys(
        root: &str,
        keys: &[String],
        accepts: impl Fn(&str) -> bool,
    ) -> exn::Result<bool, IoError> {
        let prefix = format!("{}/", storage_key(root)?);
        for key in keys {
            if !storage_key(key)?
                .strip_prefix(&prefix)
                .is_some_and(&accepts)
            {
                return Ok(false);
            }
        }
        Ok(!keys.is_empty())
    }

    /// Require exclusive ownership of all listed files before replacing or deleting a dataset.
    pub fn is_parquet_dataset(root: &str, keys: &[String]) -> exn::Result<bool, IoError> {
        check_parquet_keys(root, keys, parquet_member)
    }

    /// A directory may be readable even when its filenames do not establish ownership.
    pub fn is_parquet_layout(root: &str, keys: &[String]) -> exn::Result<bool, IoError> {
        check_parquet_keys(root, keys, |relative| {
            (!relative.contains('/') && !native_component(relative)) || parquet_member(relative)
        })
    }

    /// Inspect one directory level without opening any child table.
    pub(crate) fn visit_directory(
        location: &str,
        credentials: &StorageCredentials,
        mut visit: impl FnMut(&str, bool) -> exn::Result<(), IoError>,
    ) -> exn::Result<(), IoError> {
        credentials.location_policy().check_read_path(location)?;
        if crate::is_remote_uri(location) {
            let store = crate::OpenDalObjectStore::from_uri(location, credentials.clone())?;
            let uri = location.to_owned();
            let entries = match crate::run_io(async move { store.list_entries(&uri, false).await })
            {
                Ok(entries) => entries,
                Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            for entry in entries {
                visit(
                    entry.uri.rsplit('/').next().ok_or_else(unowned)?,
                    entry.is_dir,
                )?;
            }
        } else {
            let path = crate::local_path_from_location(location)?;
            let entries = match crate::local_io::read_dir(&path) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(local_access_error(&path, e).into()),
            };
            for entry in entries {
                let entry = entry.map_err(|e| local_access_error(&path, e))?;
                let kind = entry
                    .file_type()
                    .map_err(|e| local_access_error(&path, e))?;
                visit(
                    entry.file_name().to_str().ok_or_else(unowned)?,
                    kind.is_dir(),
                )?;
            }
        }
        Ok(())
    }

    /// A snapshot, partition or individual part is never an independent write target.
    /// Resolve the physical path before walking parents, even for a newly created leaf.
    pub fn validate_dataset_ancestors(
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<(), IoError> {
        let file = crate::is_supported_data_extension(location)
            || crate::goose_db::is_goose_location(location);
        validate_write_ancestors(location, credentials, SinkWriteMode::Overwrite, file)
    }

    fn matches_extension(ext: &str, extension: &str) -> bool {
        ext.eq_ignore_ascii_case(extension)
            || (extension == "jsonl" && ext.eq_ignore_ascii_case("ndjson"))
    }

    pub(crate) fn dataset_filename(name: &str, extension: &str) -> bool {
        name.rsplit_once('.')
            .is_some_and(|(_, ext)| matches_extension(ext, extension))
    }

    fn nested() -> IoError {
        IoError::invalid_sql("Cannot modify a child of an existing dataset")
    }

    /// Both flat and Hive datasets read independently named Parquet files at their root.
    /// Only inspect the immediate parent, and only when replacing or removing an existing file.
    fn check_parquet_child(
        parent: &str,
        name: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<(), IoError> {
        let mut exists = false;
        let mut multipart = false;
        visit_directory(parent, credentials, |entry, dir| {
            exists |= !dir && entry == name;
            multipart |= if dir {
                hive_partition(entry)
            } else {
                parquet_member(entry)
            };
            Ok(())
        })?;
        if exists && multipart {
            exn::bail!(nested());
        }
        Ok(())
    }

    pub(crate) fn validate_write_ancestors(
        location: &str,
        credentials: &StorageCredentials,
        mode: SinkWriteMode,
        file: bool,
    ) -> exn::Result<(), IoError> {
        let destructive = mode == SinkWriteMode::Overwrite;
        if crate::is_remote_uri(location) {
            let uri = crate::canonicalize_remote_uri(location)?;
            let scoped = credentials.lookup_location_now(&uri)?.is_some();
            let target = uri.trim_end_matches('/');
            let mut child = target;
            while let Some((parent, component)) = child.rsplit_once('/')
                && parent.contains("://")
            {
                if (child != target || !file) && hive_partition(component)
                    || parquet_member(component)
                {
                    exn::bail!(nested());
                }
                // A REST catalog assigns table locations. Its grants cover one table only, so
                // the ancestors are neither readable nor this writer's to check.
                if credentials.table_publisher().is_some() {
                    child = parent;
                    continue;
                }
                let metadata = crate::child_uri(parent, "metadata");
                if scoped && credentials.for_location_now(&metadata).is_none() {
                    exn::bail!(IoError::invalid_sql(
                        "Cannot verify dataset ownership without access to ancestor Iceberg metadata"
                    ));
                }
                visit_directory(&metadata, credentials, |name, _| {
                    if crate::iceberg::metadata::is_metadata_marker(name) {
                        exn::bail!(nested());
                    }
                    Ok(())
                })?;
                if destructive && child == target && file && dataset_filename(component, "parquet")
                {
                    check_parquet_child(parent, component, credentials)?;
                }
                child = parent;
            }
            return Ok(());
        }

        let target =
            crate::LocalPathPolicy::resolve_path(&crate::local_path_from_location(location)?)?;
        let policy = &credentials.location_policy().local;
        for child in target.ancestors() {
            let Some(parent) = child.parent() else { break };
            let name = child
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(unowned)?;
            if hive_partition(name) && (child != target || !file || child.is_dir())
                || child == target && parquet_member(name)
            {
                exn::bail!(nested());
            }
            if destructive
                && child == target
                && dataset_filename(name, "parquet")
                && target.is_file()
            {
                check_parquet_child(parent.to_str().ok_or_else(unowned)?, name, credentials)?;
            }
            // An enclosing table can lie above a confined root. Refuse an inaccessible
            // metadata directory without opening it or following it outside the policy.
            let metadata = parent.join("metadata");
            if metadata
                .try_exists()
                .map_err(|e| local_access_error(&metadata, e))?
            {
                policy.check_path(&metadata)?;
                if crate::iceberg::metadata::try_is_iceberg_table_dir(parent)? {
                    exn::bail!(nested());
                }
            }
        }
        Ok(())
    }

    /// Validate the whole inventory before deleting any file. Delete only enumerated files,
    /// so a new child arriving during removal can never be swept up by a recursive delete.
    pub fn purge_dataset_directory(
        location: &str,
        source: &dyn TableSource,
        credentials: &StorageCredentials,
    ) -> exn::Result<(), IoError> {
        let policy = credentials.location_policy();
        policy.check_read_path(location)?;
        policy.check_write_path(location)?;
        let remote = crate::is_remote_uri(location);
        let _lock = if remote {
            None
        } else {
            Some(lock_sink_target(&crate::local_path_from_location(
                location,
            )?)?)
        };
        validate_dataset_ancestors(location, credentials)?;
        let root = storage_key(location)?;
        let prefix = format!("{root}/");
        let parquet = source.as_any().downcast_ref::<crate::ParquetTableSource>();
        let goose = source.as_any().downcast_ref::<crate::GooseTableSource>();
        let expected: HashSet<String> = if let Some(table) = parquet {
            table
                .keys()
                .iter()
                .map(|key| storage_key(key))
                .collect::<exn::Result<_, _>>()?
        } else if let Some(table) = goose {
            table
                .keys()
                .iter()
                .map(|key| storage_key(key))
                .collect::<exn::Result<_, _>>()?
        } else if source.as_any().is::<crate::IcebergTableSource>() {
            crate::iceberg::compact::purge_files(location, credentials)?
        } else {
            exn::bail!(unowned());
        };

        let mut parents = HashSet::new();
        for key in &expected {
            let relative = key.strip_prefix(&prefix).ok_or_else(unowned)?;
            let valid = if parquet.is_some() {
                parquet_member(relative)
            } else if goose.is_some() {
                dataset_member(relative, "goose")
            } else {
                (relative.starts_with("metadata/") || relative.starts_with("data/"))
                    && !relative.split('/').any(native_component)
            };
            if !valid {
                exn::bail!(unowned());
            }
            let mut path = relative;
            while let Some((parent, _)) = path.rsplit_once('/') {
                parents.insert(parent);
                path = parent;
            }
        }
        if parquet.is_none() && goose.is_none() {
            // An empty Iceberg table may have an empty data directory.
            parents.insert("data");
        }
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        let mut check = |key: String, is_dir: bool| -> exn::Result<(), IoError> {
            let relative = key.strip_prefix(&prefix).ok_or_else(unowned)?;
            policy.check_write_path(&key)?;
            if is_dir && parents.contains(relative) {
                dirs.push(key);
            } else if !is_dir && expected.contains(&key) {
                files.push(key);
            } else {
                exn::bail!(unowned());
            }
            Ok(())
        };
        if remote {
            let store = crate::OpenDalObjectStore::from_uri(location, credentials.clone())?;
            let uri = root.clone();
            for entry in crate::run_io(async move { store.list_entries(&uri, true).await })? {
                check(entry.uri, entry.is_dir)?;
            }
        } else {
            let mut pending = vec![Path::new(&root).to_owned()];
            while let Some(dir) = pending.pop() {
                for entry in
                    crate::local_io::read_dir(&dir).map_err(|e| local_access_error(&dir, e))?
                {
                    let entry = entry.map_err(|e| local_access_error(&dir, e))?;
                    let path = entry.path();
                    let kind = entry
                        .file_type()
                        .map_err(|e| local_access_error(&path, e))?;
                    if !kind.is_file() && !kind.is_dir() {
                        exn::bail!(unowned());
                    }
                    check(
                        path.to_str()
                            .ok_or_else(unowned)?
                            .replace(std::path::MAIN_SEPARATOR, "/"),
                        kind.is_dir(),
                    )?;
                    if kind.is_dir() {
                        pending.push(path);
                    }
                }
            }
        }
        if files.is_empty() || (parquet.is_some() && files.len() != expected.len()) {
            exn::bail!(unowned());
        }
        super::delete_location_files(&files, credentials)?;
        if !remote {
            for dir in dirs.iter().rev().chain([&root]) {
                std::fs::remove_dir(dir).map_err(|e| local_access_error(Path::new(dir), e))?;
            }
            super::invalidate_local_snapshots(location);
        }
        Ok(())
    }
}
use std::path::PathBuf;

pub use dataset::hive_partition;
pub use dataset::is_parquet_dataset;
pub use dataset::is_parquet_layout;
pub use dataset::purge_dataset_directory;
pub use dataset::validate_dataset_ancestors;

pub fn is_dedicated_dir_location(root: &str, keys: &[String]) -> bool {
    if crate::contains_glob(root) {
        return false;
    }
    if crate::is_remote_uri(root) {
        if crate::is_supported_data_extension(root) || keys.is_empty() {
            return false;
        }
        let trimmed = root.trim_end_matches('/');
        // Require a prefix inside the bucket (not a bare `s3://bucket` root).
        let after_scheme = trimmed
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or(trimmed);
        if !after_scheme.contains('/') {
            return false;
        }
        let prefix = format!("{trimmed}/");
        keys.iter().all(|k| k.starts_with(&prefix))
    } else {
        crate::local_path_from_location(root).is_ok_and(|p| p.is_dir())
    }
}

pub fn same_storage_location(a: &str, b: &str) -> bool {
    let a_rem = crate::is_remote_uri(a);
    let b_rem = crate::is_remote_uri(b);
    if a_rem != b_rem {
        return false;
    }
    if a_rem {
        return a.trim_end_matches('/') == b.trim_end_matches('/')
            || matches!((crate::canonicalize_remote_uri(a), crate::canonicalize_remote_uri(b)),
                (Ok(left), Ok(right)) if left == right);
    }
    let pa = crate::local_path_from_location(a).unwrap_or_else(|_| PathBuf::from(a));
    let pb = crate::local_path_from_location(b).unwrap_or_else(|_| PathBuf::from(b));
    let ca = crate::LocalPathPolicy::resolve_path(&pa)
        .or_else(|_| std::fs::canonicalize(&pa))
        .unwrap_or(pa);
    let cb = crate::LocalPathPolicy::resolve_path(&pb)
        .or_else(|_| std::fs::canonicalize(&pb))
        .unwrap_or(pb);
    ca == cb
}

pub fn delete_location_directory(
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    if location.is_empty() || location == "memory://" {
        return Ok(());
    }
    if crate::is_remote_uri(location) {
        let store = crate::OpenDalObjectStore::from_uri(location, credentials.clone())?;
        let loc = location.to_owned();
        crate::run_io(async move { store.delete_prefix(&loc).await })?;
        return Ok(());
    }
    let path = crate::local_path_from_location(location)?;
    credentials.location_policy().check_write_path(location)?;
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path)
            .map_err(|error| crate::local_access_error(&path, error))?,
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(crate::local_access_error(&path, error).into()),
    }
    invalidate_local_snapshots(location);
    Ok(())
}

pub fn delete_location_files(
    paths: &[String],
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    let mut remote_store: Option<crate::OpenDalObjectStore> = None;
    for loc in paths {
        if loc.is_empty() || loc == "memory://" {
            continue;
        }
        if crate::is_remote_uri(loc) {
            if remote_store.is_none() {
                remote_store = Some(crate::OpenDalObjectStore::from_uri(
                    loc,
                    credentials.clone(),
                )?);
            }
            if let Some(ref st) = remote_store {
                let st = st.clone();
                let loc_owned = loc.clone();
                match crate::run_io(async move { st.delete_object(&loc_owned).await }) {
                    Ok(()) => {}
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => {}
                    Err(e) => return Err(e),
                }
            }
        } else {
            let path = crate::local_path_from_location(loc)?;
            credentials.location_policy().check_write_path(loc)?;
            match path.symlink_metadata() {
                Ok(meta) if meta.is_file() || meta.is_symlink() => std::fs::remove_file(&path)
                    .map_err(|error| crate::local_access_error(&path, error))?,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(crate::local_access_error(&path, error).into()),
            }
            invalidate_local_snapshots(loc);
        }
    }
    Ok(())
}

pub(crate) fn invalidate_local_snapshots(location: &str) {
    if let Ok(path) = crate::absolute_local_path(location) {
        crate::IoGlobalContext::current()
            .parquet_snapshots
            .invalidate(Some(&path));
    }
}
