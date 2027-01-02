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

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;

use goose_vector::source::TableStorage;

use crate::IoError;
use crate::TableSource;
use crate::credentials::StorageCredentials;
use crate::dataset_layout::DatasetEntryKind;
use crate::dataset_layout::ancestor_has_existing_dataset;
use crate::dataset_layout::classify_relative_entry;
use crate::dataset_layout::destructive_entry_error;
use crate::dataset_layout::is_benign_folder_marker;
use crate::dataset_layout::is_goose_owned_dataset_file;
use crate::dataset_layout::is_hive_partition_dir;
use crate::dataset_layout::is_native_goose_component;
use crate::dataset_layout::matches_dataset_extension;
use crate::iceberg::rest_table::StorageCredentialsRestExt as _;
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
    is_native_goose_component(name)
}

/// A storage location in canonical form. Two spellings of one place compare equal: `s3a://` and
/// `s3n://` URIs become `s3://`, local paths and `file://` URIs become resolved `file://` URIs,
/// and trailing slashes are dropped.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StorageLocation(String);

impl StorageLocation {
    pub fn parse(location: &str) -> exn::Result<Self, IoError> {
        let canonical = if crate::is_remote_uri(location) {
            crate::canonicalize_remote_uri(location)?
        } else {
            let path =
                crate::LocalPathPolicy::resolve_path(&crate::local_path_from_location(location)?)?;
            crate::iceberg::metadata::path_to_file_uri(&path)?
        };
        let trimmed = canonical.trim_end_matches('/');
        let normalized = if trimmed == "file:" {
            "file:///".to_owned()
        } else {
            trimmed.to_owned()
        };
        Ok(Self(normalized))
    }

    /// Like [`Self::parse`], but the only remote locations accepted are S3 URIs, which catalog
    /// pointers require for conditional writes.
    pub fn parse_s3_warehouse(location: &str) -> exn::Result<Self, IoError> {
        if crate::is_remote_uri(location)
            && !crate::iceberg::s3_cas_catalog::is_s3_warehouse_uri(location)
        {
            exn::bail!(IoError::invalid_sql(
                "Iceberg catalog requires an s3:// warehouse URI"
            ));
        }
        Self::parse(location)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_remote(&self) -> bool {
        crate::is_remote_uri(&self.0)
    }

    /// The path of this location below `parent`, or `None` when it is not strictly inside.
    pub(crate) fn relative_to(&self, parent: &Self) -> Option<&str> {
        let rest = self.0.strip_prefix(parent.as_str())?;
        let rest = if parent.as_str().ends_with('/') {
            rest
        } else {
            rest.strip_prefix('/')?
        };
        (!rest.is_empty()).then_some(rest)
    }

    /// Whether this location lies strictly inside `parent`.
    pub fn is_child_of(&self, parent: &Self) -> bool {
        self.relative_to(parent).is_some()
    }

    /// The directory a versioned overwrite of this table writes to: a sibling named after the
    /// run, replacing the version suffix of an earlier overwrite.
    pub(crate) fn next_version(&self, run_id: &str) -> Self {
        Self(format!("{}-v-{run_id}", strip_version_suffix(&self.0)))
    }

    /// Whether both locations name the same table, ignoring which version directory holds it.
    pub(crate) fn same_generic_root(&self, location: &str) -> bool {
        Self::parse(location)
            .is_ok_and(|other| strip_version_suffix(&other.0) == strip_version_suffix(&self.0))
    }

    /// The directory that contains this location.
    pub(crate) fn parent(&self) -> Option<&str> {
        let (parent, leaf) = self.0.rsplit_once('/')?;
        if leaf.is_empty() {
            return None;
        }
        if parent == "file://" {
            return Some("file:///");
        }
        if let Some(rest) = parent.strip_prefix("file://") {
            return (!rest.is_empty()).then_some(parent);
        }
        (parent.contains("://") && !parent.ends_with("://")).then_some(parent)
    }

    /// Whether `location` is another spelling of this one. An unreadable spelling never matches.
    pub(crate) fn matches(&self, location: &str) -> bool {
        Self::parse(location).is_ok_and(|other| other == *self)
    }
}

impl std::fmt::Display for StorageLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<StorageLocation> for String {
    fn from(location: StorageLocation) -> Self {
        location.0
    }
}

/// Drops the `-v-<run_id>` a versioned overwrite appended. A user may also name a directory
/// `x-v-y`, so the ID must be one this engine generates, or follow a generated table UUID.
pub(crate) fn strip_version_suffix(location: &str) -> &str {
    let leaf = location.rfind('/').map_or(0, |slash| slash + 1);
    let Some(split) = location[leaf..].rfind("-v-") else {
        return location;
    };
    let (base, run_id) = (&location[..leaf + split], &location[leaf + split + 3..]);
    let owned = crate::dataset_layout::is_generated_run_id(run_id)
        || (crate::iceberg::s3_cas_catalog::strip_uuid_v4_suffix(base) != base
            && crate::sink::validate_sink_run_id(run_id).is_ok());
    if owned && split > 0 { base } else { location }
}

/// What removing a table did to its files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeOutcome {
    /// The caller asked to keep the files.
    NotRequested,
    /// Every file of the table was removed.
    Purged { files_deleted: usize },
}

/// Drops a text codec suffix, so `part.csv.gz` classifies like `part.csv`. A codec is stripped
/// only when the remaining filename carries a data extension for `extension`, so foreign sidecars
/// like `notes$folder$.gz` never look like benign markers.
fn without_text_codec<'a>(name: &'a str, extension: &str) -> &'a str {
    if !matches!(extension, "csv" | "tsv" | "jsonl" | "ndjson" | "json") {
        return name;
    }
    match name.rsplit_once('.') {
        Some((stem, codec))
            if (codec.eq_ignore_ascii_case("gz") || codec.eq_ignore_ascii_case("zst"))
                && dataset_filename(stem, extension) =>
        {
            stem
        }
        _ => name,
    }
}

/// Extensions of the data files of a dataset in `format`.
fn dataset_extensions_in(lh: &crate::LakehouseGlobalContext, format: &str) -> Vec<String> {
    let format = format.trim().to_ascii_lowercase();
    match format.as_str() {
        "jsonl" | "ndjson" | "json" => vec!["jsonl".into(), "ndjson".into(), "json".into()],
        "parquet" | "goose" | "csv" | "tsv" | "avro" => vec![format],
        _ => dataset_extensions_from_registry(lh, &format),
    }
}

fn builtin_dataset_extensions(format: &str) -> Option<Vec<String>> {
    let format = format.trim().to_ascii_lowercase();
    match format.as_str() {
        "jsonl" | "ndjson" | "json" => Some(vec!["jsonl".into(), "ndjson".into(), "json".into()]),
        "parquet" | "goose" | "csv" | "tsv" | "avro" => Some(vec![format]),
        _ => None,
    }
}

fn dataset_extensions(format: &str) -> Vec<String> {
    builtin_dataset_extensions(format).unwrap_or_else(|| {
        dataset_extensions_in(
            &crate::LakehouseGlobalContext::of(&crate::object_store::default_host()),
            format,
        )
    })
}

fn dataset_extensions_from_registry(
    lh: &crate::LakehouseGlobalContext,
    format: &str,
) -> Vec<String> {
    lh.format_registry()
        .get(format)
        .map(|driver| {
            std::iter::once(driver.sink_file_extension())
                .chain(driver.extensions().iter().copied())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_else(|| vec![format.to_owned()])
}

fn classify_dataset_member(
    relative: &str,
    is_dir: bool,
    byte_len: u64,
    extensions: &[String],
) -> DatasetEntryKind {
    let leaf = relative.rsplit('/').next().unwrap_or(relative);
    if leaf.ends_with("$folder$") && !is_benign_folder_marker(leaf, is_dir, byte_len) {
        return DatasetEntryKind::ForeignUnknown;
    }
    let mut kind = DatasetEntryKind::ForeignUnknown;
    for extension in extensions {
        kind = classify_relative_entry(without_text_codec(relative, extension), is_dir, extension);
        if !kind.blocks_destructive_write() {
            break;
        }
    }
    kind
}

/// The entries of a dataset directory, each of which its table owns or may sweep.
#[derive(Default)]
pub(crate) struct DatasetInventory {
    host: Option<std::sync::Arc<goose_ir::GlobalContext>>,
    root: String,
    files: Vec<String>,
    dirs: Vec<String>,
}

impl std::fmt::Debug for DatasetInventory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatasetInventory")
            .field("root", &self.root)
            .field("files", &self.files)
            .field("dirs", &self.dirs)
            .finish()
    }
}

impl DatasetInventory {
    /// Lists `location` without changing anything. One entry that does not belong to a dataset
    /// in `format` fails the whole inventory.
    pub(crate) fn validate(
        location: &str,
        format: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::validate_for_host(
            &crate::object_store::default_host(),
            location,
            format,
            credentials,
        )
    }

    pub(crate) fn validate_for_host(
        host: &std::sync::Arc<goose_ir::GlobalContext>,
        location: &str,
        format: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let policy = credentials.location_policy();
        policy.check_read_path(location)?;
        policy.check_write_path(location)?;
        let io = crate::IoGlobalContext::of(host);
        let lh = crate::LakehouseGlobalContext::of(host);
        let extensions = dataset_extensions_in(&lh, format);
        let mut inv = if crate::is_remote_uri(location) {
            Self::validate_remote(host, location, &extensions, credentials)?
        } else {
            Self::validate_local(&io, location, &extensions, credentials)?
        };
        inv.host = Some(std::sync::Arc::clone(host));
        Ok(inv)
    }

    fn validate_remote(
        host: &std::sync::Arc<goose_ir::GlobalContext>,
        location: &str,
        extensions: &[String],
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let root = String::from(StorageLocation::parse(location)?);
        let prefix = format!("{root}/");
        let store = crate::OpenDalObjectStore::from_uri_for_host(
            std::sync::Arc::clone(host),
            &root,
            credentials.clone(),
        )?;
        let mut inventory = Self {
            root: root.clone(),
            ..Self::default()
        };
        let (st, uri) = (store.clone(), root.clone());
        let entries =
            match crate::object_store::run_io_on(
                host,
                async move { st.list_entries(&uri, true).await },
            ) {
                Ok(entries) => entries,
                Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => Vec::new(),
                Err(e) => return Err(e),
            };
        for entry in entries {
            let relative = entry.uri.strip_prefix(&prefix).ok_or_else(|| {
                IoError::cas_conflict("Listed object is outside the table directory")
            })?;
            inventory.admit(
                relative,
                &entry.uri,
                entry.is_dir,
                entry.content_length,
                extensions,
                credentials,
            )?;
        }
        // A table may also be one object, which is never listed below itself. Probe the exact
        // object regardless of extension so an extensionless object sharing a prefix with child
        // files is rejected as ambiguous rather than partially purged.
        let uri = root.clone();
        if crate::object_store::run_io_on(host, async move { store.object_exists(&uri).await })? {
            if !inventory.files.is_empty()
                || !inventory.dirs.is_empty()
                || !has_extension(&root, extensions)
            {
                exn::bail!(unowned());
            }
            inventory.files.push(root);
        }
        Ok(inventory)
    }

    fn validate_local(
        io: &crate::IoGlobalContext,
        location: &str,
        extensions: &[String],
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let path = crate::local_path_from_location(location)?;
        let meta = match path.symlink_metadata() {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(local_access_error(&path, e).into()),
        };
        let display = |path: &Path| -> exn::Result<String, IoError> {
            Ok(path.to_str().ok_or_else(unowned)?.to_owned())
        };
        let mut inventory = Self {
            root: display(&path)?,
            ..Self::default()
        };
        if meta.is_file() && has_extension(&inventory.root, extensions) {
            inventory.files.push(inventory.root.clone());
            return Ok(inventory);
        }
        if !meta.is_dir() {
            exn::bail!(destructive_entry_error(
                DatasetEntryKind::ForeignUnknown,
                &inventory.root
            ));
        }
        let mut pending = vec![path.clone()];
        while let Some(dir) = pending.pop() {
            for entry in
                crate::local_io::read_dir_in(io, &dir).map_err(|e| local_access_error(&dir, e))?
            {
                let entry = entry.map_err(|e| local_access_error(&dir, e))?;
                let child = entry.path();
                let kind = entry
                    .file_type()
                    .map_err(|e| local_access_error(&child, e))?;
                let key = display(&child)?;
                if !kind.is_file() && !kind.is_dir() {
                    exn::bail!(destructive_entry_error(
                        DatasetEntryKind::ForeignUnknown,
                        &key
                    ));
                }
                let byte_len = if kind.is_file() {
                    entry
                        .metadata()
                        .map_err(|e| local_access_error(&child, e))?
                        .len()
                } else {
                    0
                };
                let relative = display(child.strip_prefix(&path).map_err(|_| unowned())?)?
                    .replace(std::path::MAIN_SEPARATOR, "/");
                inventory.admit(
                    &relative,
                    &key,
                    kind.is_dir(),
                    byte_len,
                    extensions,
                    credentials,
                )?;
                if kind.is_dir() {
                    pending.push(child);
                }
            }
        }
        Ok(inventory)
    }

    fn admit(
        &mut self,
        relative: &str,
        key: &str,
        is_dir: bool,
        byte_len: u64,
        extensions: &[String],
        credentials: &StorageCredentials,
    ) -> exn::Result<(), IoError> {
        let kind = classify_dataset_member(relative, is_dir, byte_len, extensions);
        if kind.blocks_destructive_write() {
            exn::bail!(destructive_entry_error(kind, &crate::redact_uri(key)));
        }
        credentials.location_policy().check_write_path(key)?;
        if is_dir {
            self.dirs.push(key.to_owned());
        } else {
            self.files.push(key.to_owned());
        }
        Ok(())
    }

    pub(crate) fn files(&self) -> &[String] {
        &self.files
    }

    /// Leaves out files that must stay.
    pub(crate) fn without(mut self, keep: &std::collections::BTreeSet<String>) -> Self {
        self.files.retain(|file| !keep.contains(file));
        self
    }

    /// Deletes the listed files, then the directories they leave empty. Anything that arrived
    /// since the inventory stays, together with its parents.
    pub(crate) fn delete(
        mut self,
        credentials: &StorageCredentials,
    ) -> exn::Result<usize, IoError> {
        let host = self
            .host
            .take()
            .unwrap_or_else(crate::object_store::default_host);
        let io = crate::IoGlobalContext::of(&host);
        if crate::is_remote_uri(&self.root) {
            let store = crate::OpenDalObjectStore::from_uri_for_host(
                host,
                &self.root,
                credentials.clone(),
            )?;
            crate::sink::lock::delete_remote_objects(&store, &self.files, false)?;
        } else if !self.root.is_empty() {
            delete_location_files_for_host(&host, &self.files, credentials)?;
            self.dirs.push(self.root.clone());
            // A child path is longer than its parent.
            self.dirs.sort_by_key(|dir| std::cmp::Reverse(dir.len()));
            for dir in &self.dirs {
                match std::fs::remove_dir(dir) {
                    Err(e)
                        if !matches!(
                            e.kind(),
                            std::io::ErrorKind::NotFound
                                | std::io::ErrorKind::DirectoryNotEmpty
                                | std::io::ErrorKind::NotADirectory
                        ) =>
                    {
                        return Err(local_access_error(Path::new(dir), e).into());
                    }
                    _ => {}
                }
            }
            invalidate_local_snapshots_in(&io, &self.root);
        }
        Ok(self.files.len())
    }
}

fn has_extension(location: &str, extensions: &[String]) -> bool {
    extensions
        .iter()
        .any(|ext| dataset_filename(without_text_codec(location, ext), ext))
}

/// The writer escapes embedded '=' characters and preserves empty values and dots.
pub fn hive_partition(dir: &str) -> bool {
    is_hive_partition_dir(dir)
}

// Flat files are independently addressable tables. Only Goose writer part names
// provide evidence of ownership outside a partition directory.
pub(crate) fn dataset_file(name: &str, partitioned: bool, extension: &str) -> bool {
    is_goose_owned_dataset_file(name, partitioned, extension)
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

fn check_dataset_keys(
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
    check_dataset_keys(root, keys, parquet_member)
}

/// Require exclusive ownership of all listed CSV, TSV or JSONL files. `ext` is the format or
/// uncompressed extension.
pub fn is_text_dataset(root: &str, keys: &[String], ext: &str) -> exn::Result<bool, IoError> {
    let extensions = dataset_extensions(ext.trim_start_matches('.'));
    check_dataset_keys(root, keys, |relative| {
        extensions
            .iter()
            .any(|e| dataset_member(without_text_codec(relative, e), e))
    })
}

/// A directory may be readable even when its filenames do not establish ownership.
pub fn is_parquet_layout(root: &str, keys: &[String]) -> exn::Result<bool, IoError> {
    check_dataset_keys(root, keys, |relative| {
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
        let host = std::sync::Arc::clone(&store.host);
        let entries = match crate::object_store::run_io_on(&host, async move {
            store.list_entries(&uri, false).await
        }) {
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
    matches_dataset_extension(ext, extension)
}

pub(crate) fn dataset_filename(name: &str, extension: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, ext)| matches_extension(ext, extension))
}

fn nested() -> IoError {
    IoError::invalid_sql("Cannot modify a child of an existing dataset")
}

fn is_any_dataset_file_name(name: &str) -> bool {
    !crate::dataset_layout::should_skip_on_read(name, false)
        && (crate::is_supported_data_extension(name) || crate::goose_db::is_goose_location(name))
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

fn local_dir_has_existing_dataset(
    dir: &Path,
    policy: &crate::LocationPolicy,
) -> exn::Result<bool, IoError> {
    check_local_read_policy(policy, dir)?;
    if !dir.try_exists().map_err(|e| local_access_error(dir, e))? {
        return Ok(false);
    }
    let metadata = dir.join("metadata");
    let has_iceberg_metadata = if metadata
        .try_exists()
        .map_err(|e| local_access_error(&metadata, e))?
    {
        check_local_read_policy(policy, &metadata)?;
        crate::iceberg::metadata::try_is_iceberg_table_dir(dir)?
    } else {
        false
    };
    if has_iceberg_metadata {
        return Ok(true);
    }

    let mut has_root_data_file = false;
    let mut hive_stack = Vec::new();
    let entries = match crate::local_io::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(local_access_error(dir, e).into()),
    };
    for entry in entries {
        let entry = entry.map_err(|e| local_access_error(dir, e))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|e| local_access_error(&path, e))?;
        if kind.is_symlink() {
            check_local_read_policy(policy, &path)?;
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if kind.is_file() && is_any_dataset_file_name(&name) {
            has_root_data_file = true;
            break;
        }
        if kind.is_dir() && hive_partition(&name) {
            hive_stack.push(path);
        }
    }
    if has_root_data_file {
        return Ok(ancestor_has_existing_dataset(false, true, false));
    }

    let mut has_non_empty_hive_partition = false;
    while let Some(sub) = hive_stack.pop() {
        check_local_read_policy(policy, &sub)?;
        let entries = match crate::local_io::read_dir(&sub) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(local_access_error(&sub, e).into()),
        };
        for entry in entries {
            let entry = entry.map_err(|e| local_access_error(&sub, e))?;
            let path = entry.path();
            let kind = entry
                .file_type()
                .map_err(|e| local_access_error(&path, e))?;
            if kind.is_symlink() {
                check_local_read_policy(policy, &path)?;
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if kind.is_file() && is_any_dataset_file_name(&name) {
                has_non_empty_hive_partition = true;
                break;
            }
            if kind.is_dir() && hive_partition(&name) {
                hive_stack.push(path);
            }
        }
        if has_non_empty_hive_partition {
            break;
        }
    }

    Ok(ancestor_has_existing_dataset(
        false,
        false,
        has_non_empty_hive_partition,
    ))
}

fn remote_dir_has_existing_dataset(
    dir: &str,
    credentials: &StorageCredentials,
) -> exn::Result<bool, IoError> {
    credentials.location_policy().check_read_path(dir)?;
    let store = crate::OpenDalObjectStore::from_uri(dir, credentials.clone())?;
    let uri = dir.to_owned();
    let host = std::sync::Arc::clone(&store.host);
    let entries =
        match crate::object_store::run_io_on(
            &host,
            async move { store.list_entries(&uri, true).await },
        ) {
            Ok(entries) => entries,
            Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => return Ok(false),
            Err(e) => return Err(e),
        };
    let canonical = crate::canonicalize_remote_uri(dir)?;
    let prefix = format!("{}/", canonical.trim_end_matches('/'));
    let mut has_iceberg_metadata = false;
    let mut has_root_data_file = false;
    let mut has_non_empty_hive_partition = false;
    for entry in entries {
        if entry.is_dir {
            continue;
        }
        let Some(rel) = entry.uri.strip_prefix(&prefix) else {
            continue;
        };
        if rel
            .strip_prefix("metadata/")
            .is_some_and(crate::iceberg::metadata::is_metadata_marker)
        {
            has_iceberg_metadata = true;
            break;
        }
        match rel.rsplit_once('/') {
            None => {
                if is_any_dataset_file_name(rel) {
                    has_root_data_file = true;
                    break;
                }
            }
            Some((dirs, leaf)) => {
                if dirs.split('/').all(hive_partition) && is_any_dataset_file_name(leaf) {
                    has_non_empty_hive_partition = true;
                    break;
                }
            }
        }
    }
    Ok(ancestor_has_existing_dataset(
        has_iceberg_metadata,
        has_root_data_file,
        has_non_empty_hive_partition,
    ))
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
            if parquet_member(component) {
                exn::bail!(nested());
            }
            if (child != target || !file) && hive_partition(component) {
                if credentials.table_publisher().is_none() {
                    let mut root = parent;
                    while let Some((above, seg)) = root.rsplit_once('/')
                        && above.contains("://")
                        && hive_partition(seg)
                    {
                        root = above;
                    }
                    if remote_dir_has_existing_dataset(root, credentials)? {
                        exn::bail!(nested());
                    }
                } else {
                    exn::bail!(nested());
                }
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
            if destructive && child == target && file && dataset_filename(component, "parquet") {
                check_parquet_child(parent, component, credentials)?;
            }
            child = parent;
        }
        return Ok(());
    }

    let target = crate::LocalPathPolicy::resolve_path(&crate::local_path_from_location(location)?)?;
    let policy = credentials.location_policy();
    for child in target.ancestors() {
        let Some(parent) = child.parent() else { break };
        let name = child
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(unowned)?;
        if child == target && parquet_member(name) {
            exn::bail!(nested());
        }
        if hive_partition(name) && (child != target || !file || child.is_dir()) {
            let mut root = parent;
            while let Some(seg) = root.file_name().and_then(|n| n.to_str())
                && hive_partition(seg)
            {
                let Some(above) = root.parent() else { break };
                root = above;
            }
            if local_dir_has_existing_dataset(root, policy)? {
                exn::bail!(nested());
            }
        }
        if destructive && child == target && dataset_filename(name, "parquet") && target.is_file() {
            check_parquet_child(parent.to_str().ok_or_else(unowned)?, name, credentials)?;
        }
        // An enclosing table can lie above a confined root. Refuse an inaccessible
        // metadata directory without opening it or following it outside the policy.
        let metadata = parent.join("metadata");
        if metadata
            .try_exists()
            .map_err(|e| local_access_error(&metadata, e))?
        {
            check_local_read_policy(policy, &metadata)?;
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
    purge_dataset_directory_with_outcome(location, source, credentials).map(drop)
}

/// Like [`purge_dataset_directory`], and reports how many files were deleted.
pub fn purge_dataset_directory_with_outcome(
    location: &str,
    source: &dyn TableSource,
    credentials: &StorageCredentials,
) -> exn::Result<PurgeOutcome, IoError> {
    purge_dataset_directory_with_outcome_for_host(
        &crate::object_store::default_host(),
        location,
        source,
        credentials,
    )
}

fn purge_dataset_directory_with_outcome_for_host(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    location: &str,
    source: &dyn TableSource,
    credentials: &StorageCredentials,
) -> exn::Result<PurgeOutcome, IoError> {
    let io = crate::IoGlobalContext::of(host);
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
    let storage = source.storage();
    let (expected, extensions, require_all_files) = match storage {
        TableStorage::Parquet { keys, .. }
        | TableStorage::Goose(keys)
        | TableStorage::Csv(keys)
        | TableStorage::Tsv(keys)
        | TableStorage::Jsonl(keys) => (
            keys.iter()
                .map(|key| storage_key(key))
                .collect::<exn::Result<HashSet<_>, _>>()?,
            dataset_extensions(storage.format_name()),
            !matches!(storage, TableStorage::Goose(_)),
        ),
        TableStorage::Iceberg { .. } => (
            crate::iceberg::compact::purge_files(location, credentials)?,
            Vec::new(),
            false,
        ),
        _ => exn::bail!(unowned()),
    };
    let mut parents = HashSet::new();
    for key in &expected {
        let relative = key.strip_prefix(&prefix).ok_or_else(unowned)?;
        let valid = match storage {
            TableStorage::Parquet { .. } => parquet_member(relative),
            TableStorage::Goose(_) => dataset_member(relative, "goose"),
            TableStorage::Iceberg { .. } => {
                (relative.starts_with("metadata/") || relative.starts_with("data/"))
                    && !relative.split('/').any(native_component)
            }
            _ => {
                classify_dataset_member(relative, false, 0, &extensions)
                    == DatasetEntryKind::DataFile
            }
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
    if extensions.is_empty() {
        // An empty Iceberg table may have an empty data directory.
        parents.insert("data");
    }
    let mut files = Vec::new();
    let mut dirs = Vec::new();
    let mut check = |key: String, is_dir: bool, byte_len: u64| -> exn::Result<(), IoError> {
        let relative = key.strip_prefix(&prefix).ok_or_else(unowned)?;
        policy.check_write_path(&key)?;
        if is_dir && parents.contains(relative) {
            dirs.push(key);
        } else if !is_dir && expected.contains(&key) {
            files.push(key);
        } else if !extensions.is_empty() {
            let entry_kind = classify_dataset_member(relative, is_dir, byte_len, &extensions);
            if entry_kind.is_sweepable_sidecar() {
                if is_dir {
                    dirs.push(key);
                } else {
                    files.push(key);
                }
            } else {
                exn::bail!(unowned());
            }
        } else if crate::dataset_layout::is_goose_lock_sidecar(
            relative.rsplit('/').next().unwrap_or(relative),
            is_dir,
        ) {
            files.push(key);
        } else {
            exn::bail!(unowned());
        }
        Ok(())
    };
    if remote {
        let store = crate::OpenDalObjectStore::from_uri_for_host(
            std::sync::Arc::clone(host),
            location,
            credentials.clone(),
        )?;
        let uri = root.clone();
        for entry in
            crate::object_store::run_io_on(
                host,
                async move { store.list_entries(&uri, true).await },
            )?
        {
            check(entry.uri, entry.is_dir, entry.content_length)?;
        }
    } else {
        let mut pending = vec![Path::new(&root).to_owned()];
        while let Some(dir) = pending.pop() {
            for entry in
                crate::local_io::read_dir_in(&io, &dir).map_err(|e| local_access_error(&dir, e))?
            {
                let entry = entry.map_err(|e| local_access_error(&dir, e))?;
                let path = entry.path();
                let kind = entry
                    .file_type()
                    .map_err(|e| local_access_error(&path, e))?;
                if !kind.is_file() && !kind.is_dir() {
                    exn::bail!(unowned());
                }
                let byte_len = if kind.is_file() {
                    entry
                        .metadata()
                        .map_err(|e| local_access_error(&path, e))?
                        .len()
                } else {
                    0
                };
                check(
                    path.to_str()
                        .ok_or_else(unowned)?
                        .replace(std::path::MAIN_SEPARATOR, "/"),
                    kind.is_dir(),
                    byte_len,
                )?;
                if kind.is_dir() {
                    pending.push(path);
                }
            }
        }
    }
    if files.is_empty() || (require_all_files && !expected.iter().all(|k| files.contains(k))) {
        exn::bail!(unowned());
    }
    delete_location_files_for_host(host, &files, credentials)?;
    if !remote {
        // Sort deepest directories first so child sidecar dirs (e.g. `_temporary/0`) are removed
        // before their parents.
        dirs.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| b.cmp(a)));
        for dir in dirs.iter().chain([&root]) {
            std::fs::remove_dir(dir).map_err(|e| local_access_error(Path::new(dir), e))?;
        }
        invalidate_local_snapshots_in(&io, location);
    }
    Ok(PurgeOutcome::Purged {
        files_deleted: files.len(),
    })
}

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

#[cfg(feature = "test-utils")]
pub fn delete_location_directory(
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    delete_location_directory_for_host(&crate::object_store::default_host(), location, credentials)
}

#[cfg(feature = "test-utils")]
pub fn delete_location_directory_for_host(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    let io = crate::IoGlobalContext::of(host);
    delete_location_directory_with(host, location, credentials, |loc| {
        invalidate_local_snapshots_in(&io, loc);
    })
}

#[cfg(feature = "test-utils")]
fn delete_location_directory_with(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
    invalidate: impl FnOnce(&str),
) -> exn::Result<(), crate::IoError> {
    if location.is_empty() || location == "memory://" {
        return Ok(());
    }
    if crate::is_remote_uri(location) {
        let store = crate::OpenDalObjectStore::from_uri_for_host(
            std::sync::Arc::clone(host),
            location,
            credentials.clone(),
        )?;
        let loc = location.to_owned();
        crate::object_store::run_io_on(host, async move { store.delete_prefix(&loc).await })?;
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
    invalidate(location);
    Ok(())
}

pub fn delete_location_files(
    paths: &[String],
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    delete_location_files_for_host(&crate::object_store::default_host(), paths, credentials)
}

pub fn delete_location_files_for_host(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    paths: &[String],
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    let io = crate::IoGlobalContext::of(host);
    delete_location_files_with(host, paths, credentials, |loc| {
        invalidate_local_snapshots_in(&io, loc);
    })
}

fn delete_location_files_with(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    paths: &[String],
    credentials: &crate::credentials::StorageCredentials,
    mut invalidate: impl FnMut(&str),
) -> exn::Result<(), crate::IoError> {
    let mut remote_keys = Vec::new();
    for loc in paths {
        if loc.is_empty() || loc == "memory://" {
            continue;
        }
        if crate::is_remote_uri(loc) {
            remote_keys.push(loc.clone());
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
            invalidate(loc);
        }
    }
    if let Some(first_remote) = remote_keys.first() {
        let store = crate::OpenDalObjectStore::from_uri_for_host(
            std::sync::Arc::clone(host),
            first_remote,
            credentials.clone(),
        )?;
        crate::object_store::run_io_on(host, async move {
            store.delete_objects_batch(&remote_keys).await
        })?;
    }
    Ok(())
}

pub(crate) fn invalidate_local_snapshots_in(io: &crate::IoGlobalContext, location: &str) {
    if let Ok(path) = crate::absolute_local_path(location) {
        io.invalidate_parquet_snapshots(Some(&path));
    }
}
