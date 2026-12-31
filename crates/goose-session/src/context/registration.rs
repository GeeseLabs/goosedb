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
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::MemoryTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_lakehouse::IcebergTableSource;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;
use goose_vector::source::TableStorage;

use crate::context::SessionContext;
use crate::context::TableStorageOwnership;
use crate::error::DataFrameError;

// Bound both retained export paths and the work under the shared catalog lock.
const MAX_STORAGE_REVISIONS: usize = 4096;

/// A `(location, byte_len, version)` file freshness stamp used for catalog refresh and result
/// caching.
pub type FileStamp = (String, u64, u64);

/// Storage-kind-specific metadata carried alongside a registered table in `SessionContext`.
#[derive(Debug, Clone, Default)]
pub enum TableRegistrationKind {
    /// Memory, view, sample, or external registration without refresh-specific metadata.
    #[default]
    Other,
    /// Registered Parquet file set or directory roots with optional file freshness stamps.
    Parquet {
        roots: Vec<String>,
        files: Option<Vec<FileStamp>>,
        credentials: StorageCredentials,
    },
    /// Registered Apache Iceberg table with optional pinned snapshot and metadata stamp.
    Iceberg {
        pinned: Option<i64>,
        metadata: Option<FileStamp>,
        credentials: StorageCredentials,
    },
    /// Registered native `.goose` table.
    Goose { credentials: StorageCredentials },
    /// Registered CSV, TSV, or JSONL text table.
    Text { credentials: StorageCredentials },
    /// Registered custom-format table.
    Custom { credentials: StorageCredentials },
}

/// Authoritative registration metadata stored on `SessionSnapshot` alongside each registered table.
#[derive(Clone)]
pub struct RegisteredTableStamp {
    pub location: String,
    pub explicit_location: bool,
    pub revision: String,
    pub kind: TableRegistrationKind,
}

#[derive(Clone)]
pub(crate) enum SinkOrigin {
    Mounted(String),
    Explicit,
}

impl SinkOrigin {
    pub(crate) fn mount(&self) -> Option<&str> {
        match self {
            Self::Mounted(alias) => Some(alias),
            Self::Explicit => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CommittedTable {
    pub source: Arc<dyn TableSource>,
    pub target: SinkTableTarget,
    pub origin: SinkOrigin,
}

#[derive(Default)]
pub struct StorageRevisions {
    paths: BTreeMap<String, u64>,
    floor: u64,
}

impl StorageRevisions {
    /// Cursors older than retained history must conservatively refresh every source.
    pub fn changed_since(&self, cursor: u64, matches: impl Fn(&str) -> bool) -> bool {
        cursor < self.floor
            || self
                .paths
                .iter()
                .any(|(path, revision)| *revision > cursor && matches(path))
    }

    pub fn record(&mut self, path: String, revision: u64) {
        if self.paths.len() == MAX_STORAGE_REVISIONS && !self.paths.contains_key(&path) {
            // Compact a whole generation. Older cursors must discard every mounted reader.
            self.paths.clear();
            self.floor = revision;
        }
        self.paths.insert(path, revision);
    }
}

impl SessionContext {
    pub fn register_parquet_locations(
        &mut self,
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let src = Arc::new(
            ParquetTableSource::open_locations(name_s.clone(), locations.clone(), credentials)
                .map_err(DataFrameError::from_io)?,
        );
        let directory = match locations.as_slice() {
            [root] => Some(root.as_str()),
            _ => None,
        };
        self.register_parquet_source(
            name_s,
            src,
            directory.map(|root| SinkTableTarget {
                path: root.to_owned(),
                format: SinkFormat::Parquet,
                partition_by: Vec::new(),
                options: Default::default(),
            }),
            directory,
        );
        Ok(())
    }

    /// Registers an opened Parquet source with its explicit directory root, if any.
    pub fn register_parquet_source(
        &mut self,
        name: impl Into<String>,
        source: Arc<ParquetTableSource>,
        target: Option<SinkTableTarget>,
        directory_root: Option<&str>,
    ) {
        let ownership = storage_ownership(source.storage(), directory_root);
        // A file list or glob grants no write authority over its parent.
        let target = target.filter(|target| match &ownership {
            TableStorageOwnership::Directory { location } => goose_lakehouse::same_storage_location(location, &target.path),
            TableStorageOwnership::Files { paths } => matches!(paths.as_slice(), [file] if goose_lakehouse::same_storage_location(file, &target.path)),
            // Explicit registration permits appending to a directory of named files.
            // It does not establish exclusive ownership for replacement or purge.
            TableStorageOwnership::PinnedOrExternal { .. } => directory_root.is_some_and(|root| {
                goose_lakehouse::same_storage_location(root, &target.path)
                    && goose_lakehouse::is_parquet_layout(root, source.keys()).unwrap_or(false)
            }),
            TableStorageOwnership::Memory => false,
        });
        self.register_source(name.into(), source, target, ownership);
    }

    pub fn register_iceberg_location(
        &mut self,
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let src = Arc::new(
            IcebergTableSource::open_location(name_s.clone(), location, snapshot_id, credentials)
                .map_err(DataFrameError::from_io)?,
        );
        let is_pinned_meta =
            snapshot_id.is_some() || location.trim_end_matches('/').ends_with(".json");
        let sink = if is_pinned_meta {
            None
        } else {
            let path = if goose_io::is_remote_uri(location) {
                location.to_owned()
            } else {
                goose_io::local_path_from_location(location)
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| location.to_owned())
            };
            src.writable_options()
                .map_err(DataFrameError::from_io)?
                .map(
                    |mut options| -> exn::Result<SinkTableTarget, DataFrameError> {
                        options
                            .normalize_iceberg_write_options()
                            .map_err(DataFrameError::from)?;
                        Ok(SinkTableTarget {
                            path,
                            format: SinkFormat::Iceberg,
                            partition_by: src.partition_columns(),
                            options,
                        })
                    },
                )
                .transpose()?
        };
        let ownership = if is_pinned_meta {
            TableStorageOwnership::PinnedOrExternal {
                reason: "pinned snapshot or metadata JSON Iceberg tables",
            }
        } else {
            TableStorageOwnership::Directory {
                location: location.to_owned(),
            }
        };
        self.register_table_with_sink_target(name_s.clone(), src, sink);
        self.table_storage.insert(name_s, ownership);
        self.clear_adhoc_sources();
        Ok(())
    }

    /// Reports whether purging a registered table would delete the entire dataset directory.
    pub fn owns_storage_directory(&self, name: &str) -> bool {
        matches!(
            self.table_storage.get(name),
            Some(TableStorageOwnership::Directory { .. })
        )
    }

    /// Refreshes database-owned names unless a session-local table shadows them.
    pub fn refresh_shared_catalog(&mut self, shared: &Self) {
        if self.inherited_revision == Some(shared.catalog_revision) {
            return;
        }
        for (name, previous) in std::mem::take(&mut self.inherited_tables) {
            // External tables follow the bound runtime, including on a fork.
            if self.external_locations(&name).is_none()
                && self
                    .catalog
                    .get(&name)
                    .is_some_and(|v| Arc::ptr_eq(v, &previous))
            {
                self.unregister_table(&name);
            }
        }
        if self.storage_revision < shared.storage_revision {
            let history = &shared.storage_revisions;
            if self.storage_revision < history.floor {
                for name in self.mounted_sinks().cloned().collect::<Vec<_>>() {
                    self.unregister_table(&name);
                }
            }
            // Inherited readers were removed above. Private SQL names can also
            // point at a destination written from another session.
            let affected = self.detach_readers(|target| {
                history.changed_since(self.storage_revision, |path| {
                    Self::reader_covers(target, path)
                })
            });
            self.refresh_detached(affected);
            self.clear_adhoc_sources();
            self.storage_revision = shared.storage_revision;
        }
        for (name, source) in &shared.catalog {
            if shared.pending_tables.read().contains_key(name)
                || shared.external_locations(name).is_some()
                || (shared.sink_mount(name).is_some()
                    && shared.runtime_mount_for_table(name) != self.runtime_mount_for_table(name))
            {
                continue;
            }
            if !self.catalog.contains_key(name) {
                self.copy_registration(shared, name);
                self.inherited_tables.insert(name.clone(), source.clone());
            }
        }
        self.inherited_revision = Some(shared.catalog_revision);
    }

    pub(crate) fn note_storage_commit(&self, location: &str) {
        if let Some(locations) = &self.committed_locations {
            locations.lock().push(location.to_owned());
        }
        self.clear_adhoc_sources();
    }

    pub(crate) fn storage_committed(&mut self, location: &str) {
        let affected = self.detach_committed_readers(location);
        self.refresh_detached(affected);
    }

    pub(crate) fn sink_origin(&self, name: &str) -> Option<SinkOrigin> {
        match self.pending_tables.read().get(name) {
            Some(table) => table.as_ref().map(|t| t.origin.clone()),
            None => self.sink_origins.get(name).cloned(),
        }
    }

    pub(crate) fn sink_mount(&self, name: &str) -> Option<String> {
        match self.sink_origin(name)? {
            SinkOrigin::Mounted(alias) => Some(alias),
            SinkOrigin::Explicit => None,
        }
    }

    pub(crate) fn mounted_sinks(&self) -> impl Iterator<Item = &String> {
        self.sink_origins
            .iter()
            .filter_map(|(name, origin)| origin.mount().map(|_| name))
    }

    /// Maps `memory.default.<leaf>` (when no external mount shadows `memory`) or
    /// `default.<leaf>` (when the active catalog is `memory` and no external mount shadows
    /// `default`) to `<leaf>`.
    pub(crate) fn memory_relation_leaf<'a>(&self, name: &'a str) -> Option<&'a str> {
        let rel = goose_ir::RelationRef::parse(name)?;
        match rel.parts() {
            [first, schema, _]
                if first.eq_ignore_ascii_case("memory")
                    && schema.eq_ignore_ascii_case("default")
                    && self.runtime.mounts().resolve("memory").is_none() =>
            {
                let after_first = name.split_once('.')?.1;
                let leaf = after_first.split_once('.')?.1;
                (!leaf.is_empty()).then_some(leaf)
            }
            [first, _]
                if first.eq_ignore_ascii_case("default")
                    && self.runtime.database().is_none()
                    && self.runtime.mounts().resolve("default").is_none() =>
            {
                let leaf = name.split_once('.')?.1;
                (!leaf.is_empty()).then_some(leaf)
            }
            _ => None,
        }
    }

    /// True if a registered table key belongs to the built-in `memory` catalog rather than
    /// an external mount.
    pub(crate) fn is_memory_catalog_table(&self, name: &str) -> bool {
        if self.sink_mount(name).is_some() {
            return false;
        }
        matches!(
            self.table_storage.get(name),
            Some(TableStorageOwnership::Memory)
        ) || self
            .registered_target_direct(name)
            .is_some_and(|t| t.format == SinkFormat::Memory)
            || self.runtime_mount_for_table(name).is_none()
    }

    pub(crate) fn registered_source_direct(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        match self.pending_tables.read().get(name) {
            Some(table) => table.as_ref().map(|t| t.source.clone()),
            None => self.catalog.get(name).cloned(),
        }
    }

    fn registered_target_direct(&self, name: &str) -> Option<SinkTableTarget> {
        match self.pending_tables.read().get(name) {
            Some(table) => table.as_ref().map(|t| t.target.clone()),
            None => self.sink_targets.get(name).cloned(),
        }
    }

    /// Returns the canonical registered table key in `self.catalog` / `self.pending_tables`,
    /// resolving `memory.default.<leaf>`, `default.<leaf>`, and single-segment quoted identifiers
    /// (e.g. `"literal.dot"` -> `literal.dot`) to their registered key.
    pub fn canonical_registered_name<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        self.resolve_registered_key(name)
    }

    fn resolve_single_segment_key<'a>(&'a self, candidate: &'a str) -> Option<&'a str> {
        if self.registered_source_direct(candidate).is_some() {
            return Some(candidate);
        }
        let rel = goose_ir::RelationRef::parse(candidate)?;
        let [single] = rel.parts() else {
            return None;
        };
        if single == candidate {
            return None;
        }
        if let Some((key, _)) = self.catalog.get_key_value(single)
            && self.registered_source_direct(key).is_some()
        {
            return Some(key.as_str());
        }
        // Handle pending-only registrations with no escaped quotes by slicing the inner text.
        if let Some(inner) = candidate
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            && inner == single
            && self.registered_source_direct(inner).is_some()
        {
            return Some(inner);
        }
        None
    }

    pub(crate) fn resolve_registered_key<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        if let Some(key) = self.resolve_single_segment_key(name) {
            return Some(key);
        }
        let leaf = self.memory_relation_leaf(name)?;
        let key = self.resolve_single_segment_key(leaf)?;
        self.is_memory_catalog_table(key).then_some(key)
    }

    pub(crate) fn registered_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        let key = self.resolve_registered_key(name)?;
        if let Some(table) = self.pending_tables.read().get(key) {
            return table.as_ref().map(|t| t.source.clone());
        }
        self.file_snapshots
            .read()
            .get(key)
            .map(|(_, source)| source.clone())
            .or_else(|| self.catalog.get(key).cloned())
    }

    pub(crate) fn registered_target(&self, name: &str) -> Option<SinkTableTarget> {
        if let Some(target) = self.registered_target_direct(name) {
            return Some(target);
        }
        if let Some(key) = self.resolve_registered_key(name) {
            return self.registered_target_direct(key);
        }
        None
    }

    pub(crate) fn registered_catalog(&self) -> HashMap<String, Arc<dyn TableSource>> {
        let mut catalog = self.catalog.clone();
        for (name, (_, source)) in self.file_snapshots.read().iter() {
            catalog.insert(name.clone(), source.clone());
        }
        for (name, table) in self.pending_tables.read().iter() {
            if let Some(table) = table {
                catalog.insert(name.clone(), table.source.clone());
            } else {
                catalog.remove(name);
            }
        }
        catalog
    }

    fn reader_covers(target: &SinkTableTarget, location: &str) -> bool {
        crate::context::location_within_directory(&target.path, location)
            || goose_lakehouse::same_storage_location(&target.path, location)
    }

    fn affected_mounts<'a>(&'a self, location: &'a str) -> impl Iterator<Item = String> + 'a {
        self.mounted_sinks()
            .filter(move |name| {
                self.sink_targets
                    .get(*name)
                    .is_some_and(|target| Self::reader_covers(target, location))
            })
            .cloned()
    }

    // Hide old snapshots before reopening any reader. Mounted names can be
    // rediscovered, explicit destinations must retain their original mapping.
    pub(crate) fn detach_committed_readers(
        &self,
        location: &str,
    ) -> Vec<(String, SinkTableTarget)> {
        self.note_storage_commit(location);
        self.detach_readers(|target| Self::reader_covers(target, location))
    }

    fn detach_readers(
        &self,
        affected: impl Fn(&SinkTableTarget) -> bool,
    ) -> Vec<(String, SinkTableTarget)> {
        let mut reopen = Vec::new();
        let mut pending = self.pending_tables.write();
        for (name, target) in &self.sink_targets {
            if pending.contains_key(name) {
                continue;
            }
            let origin = self.sink_origins.get(name);
            if (origin.is_some() || target.format == SinkFormat::Goose) && affected(target) {
                if !matches!(origin, Some(SinkOrigin::Mounted(_))) {
                    reopen.push((name.clone(), target.clone()));
                }
                pending.insert(name.clone(), None);
            }
        }
        for (name, table) in pending.iter_mut() {
            if let Some(t) = table
                && affected(&t.target)
            {
                if matches!(t.origin, SinkOrigin::Explicit) {
                    reopen.push((name.clone(), t.target.clone()));
                }
                *table = None;
            }
        }
        reopen
    }

    // Publishing a new registration or dropping a name already removed its
    // pending entry. Reopen only aliases hidden from the writing session.
    fn refresh_detached(&mut self, affected: Vec<(String, SinkTableTarget)>) {
        for (name, target) in affected {
            if matches!(self.pending_tables.get_mut().get(&name), Some(None))
                && let Err(error) = self.reopen_sink(&name, target, SinkOrigin::Explicit)
            {
                // A stale snapshot must stay hidden even if storage was removed.
                if error.code != goose_ir::ErrorCode::TableNotFound {
                    goose_io::execution_log::warn_message(
                        "catalog_refresh_failed",
                        &goose_io::redact_uri_in_text(&error.message),
                    );
                }
            }
        }
        self.flush_pending_tables();
    }

    pub fn flush_pending_tables(&mut self) {
        for (name, table) in std::mem::take(self.pending_tables.get_mut()) {
            if let Some(table) = table {
                self.register_table_with_sink_target(&name, table.source, Some(table.target));
                self.sink_origins.insert(name, table.origin);
            } else {
                self.unregister_table(&name);
            }
        }
    }

    pub(crate) fn invalidate_mounted_readers(&mut self, location: &str) {
        for name in self.affected_mounts(location).collect::<Vec<_>>() {
            self.unregister_table(&name);
        }
    }

    pub(crate) fn catalog_changed(&mut self) {
        self.catalog_revision = self.catalog_revision.wrapping_add(1);
        self.inherited_revision = None;
    }

    pub(crate) fn copy_registration(&mut self, other: &Self, name: &str) {
        self.register_source(
            name.into(),
            other.catalog[name].clone(),
            other.sink_targets.get(name).cloned(),
            other.table_storage[name].clone(),
        );
        if let Some(owner) = other.sink_origins.get(name) {
            self.sink_origins.insert(name.into(), owner.clone());
        }
        if let Some(stamp) = other.table_stamps.get(name) {
            self.table_stamps.insert(name.into(), stamp.clone());
        }
    }

    /// Report physical publications even when a later catalog refresh fails.
    pub fn track_storage_commits<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> T,
    ) -> (T, Vec<String>) {
        let previous = self.committed_locations.replace(Default::default());
        let result = run(self);
        let paths = std::mem::replace(&mut self.committed_locations, previous)
            .unwrap_or_default()
            .into_inner();
        if let Some(parent) = &mut self.committed_locations {
            parent.get_mut().extend(paths.iter().cloned());
        }
        (result, paths)
    }

    /// Record committed destinations even if opening a replacement reader fails.
    pub fn execute_shared_statement(
        &mut self,
        baseline: &parking_lot::Mutex<Self>,
        statement: goose_sql::SqlStatement,
    ) -> exn::Result<crate::context::SqlOutput, DataFrameError> {
        let previous = self.fork();
        let (output, paths) =
            self.track_storage_commits(|ctx| ctx.execute_bound_etl_statement(statement));
        if paths.is_empty() && previous.catalog_revision == self.catalog_revision {
            return output;
        }
        let mut shared = baseline.lock();
        let concurrent = self.storage_revision != shared.storage_revision;
        let mut affected = Vec::new();
        for path in paths {
            affected.extend(shared.detach_committed_readers(&path));
            shared.catalog_changed();
            shared.storage_revision = shared.catalog_revision;
            let revision = shared.storage_revision;
            shared.storage_revisions.record(path, revision);
        }
        // Keep the old cursor if another writer committed during execution.
        if !concurrent {
            self.storage_revision = shared.storage_revision;
        }
        if output.is_ok() {
            self.publish_catalog_changes(&mut shared, &previous);
        }
        shared.refresh_detached(affected);
        output
    }

    /// Publish only names changed by this statement. Private credentials, mounts and
    /// memory tables belong to the session that created them.
    fn publish_catalog_changes(&mut self, shared: &mut Self, previous: &Self) {
        for (name, old) in &previous.catalog {
            if !self.catalog.contains_key(name)
                && (shared
                    .catalog
                    .get(name)
                    .is_some_and(|v| Arc::ptr_eq(v, old))
                    || previous
                        .sink_targets
                        .get(name)
                        .zip(shared.sink_targets.get(name))
                        .is_some_and(|(prev, curr)| {
                            goose_lakehouse::same_storage_location(&prev.path, &curr.path)
                        }))
            {
                shared.unregister_table(name);
                self.inherited_tables.remove(name);
            }
        }
        for (name, current) in &self.catalog {
            if shared.external_locations(name).is_some()
                || matches!(
                    self.table_storage.get(name),
                    None | Some(TableStorageOwnership::Memory)
                )
                || previous
                    .catalog
                    .get(name)
                    .is_some_and(|v| Arc::ptr_eq(v, current))
            {
                continue;
            }
            // A previously private source stays private across workspace changes.
            // Only an inherited source or a new name may enter the shared catalog.
            if previous.catalog.get(name).is_some_and(|old| {
                self.inherited_tables
                    .get(name)
                    .is_none_or(|source| !Arc::ptr_eq(old, source))
            }) {
                continue;
            }
            let Some(target) = self.sink_targets.get(name) else {
                continue;
            };
            if self.runtime_mount_for_table(name) != shared.runtime_mount_for_table(name) {
                continue;
            }
            let Ok(local) = self.credentials_for_sink(&target.path, Some(name)) else {
                continue;
            };
            let Ok(baseline) = shared.credentials_for_sink(&target.path, Some(name)) else {
                continue;
            };
            if local != baseline {
                continue;
            }
            // A concurrent publication can replace or drop the bound snapshot.
            // Defer only for an in-place update to the same sink target; let a
            // CREATE OR REPLACE at a new target or recreating a dropped table win.
            if let Some(old) = previous.catalog.get(name)
                && !shared
                    .catalog
                    .get(name)
                    .is_some_and(|v| Arc::ptr_eq(v, old))
            {
                let same_as_shared = shared
                    .sink_targets
                    .get(name)
                    .is_some_and(|st| same_sink_target(st, target));
                let same_as_previous = previous
                    .sink_targets
                    .get(name)
                    .is_some_and(|pt| same_sink_target(pt, target));
                if same_as_shared || same_as_previous {
                    self.inherited_tables.insert(name.clone(), current.clone());
                    continue;
                }
            }
            shared.copy_registration(self, name);
            self.inherited_tables.insert(name.clone(), current.clone());
        }
    }

    pub fn unregister_table(&mut self, name: &str) {
        let removed_catalog = self.catalog.remove(name).is_some();
        let removed_stamp = self.table_stamps.remove(name).is_some();
        if removed_catalog || removed_stamp {
            self.catalog_changed();
        }
        self.file_snapshots.get_mut().remove(name);
        self.pending_tables.get_mut().remove(name);
        self.sink_origins.remove(name);
        self.sink_targets.remove(name);
        self.table_storage.remove(name);
    }

    pub fn register_table(&mut self, name: impl Into<String>, source: Arc<dyn TableSource>) {
        self.register_table_with_sink_target(name, source, None);
    }

    /// Registers a `TableSource` together with its optional writable sink descriptor atomically so
    /// `catalog` and `sink_targets` never drift out of sync.
    pub fn register_table_with_sink_target(
        &mut self,
        name: impl Into<String>,
        source: Arc<dyn TableSource>,
        target: Option<SinkTableTarget>,
    ) {
        let ownership = infer_storage_ownership(source.as_ref(), target.as_ref());
        self.register_source(name.into(), source, target, ownership);
    }

    fn register_source(
        &mut self,
        name: String,
        source: Arc<dyn TableSource>,
        target: Option<SinkTableTarget>,
        ownership: TableStorageOwnership,
    ) {
        self.file_snapshots.get_mut().remove(&name);
        self.pending_tables.get_mut().remove(&name);
        self.sink_origins.remove(&name);
        self.table_stamps.remove(&name);
        match target {
            Some(t) => {
                self.sink_targets.insert(name.clone(), t);
            }
            None => {
                self.sink_targets.remove(&name);
            }
        }
        self.table_storage.insert(name.clone(), ownership);
        self.catalog.insert(name, source);
        self.catalog_changed();
    }

    pub fn register_memory(
        &mut self,
        name: impl Into<String>,
        schema: Schema,
        batches: Vec<RowVector>,
    ) {
        let name_s = name.into();
        let src = Arc::new(MemoryTableSource::new(name_s.clone(), schema, batches));
        self.register_source(name_s, src, None, TableStorageOwnership::Memory);
    }

    /// Publishes a new in-memory SQL table snapshot after checking its retained size.
    /// Consumes a standard `#[repr(C)]` Apache Arrow C Stream (`ArrowArrayStream`) and registers
    /// its batches as an in-memory table in this `SessionContext`.
    ///
    /// # Safety
    /// `stream` must be a valid, non-null pointer to an initialized Apache Arrow C Stream
    /// conforming to the Arrow C Stream Interface specification.
    pub unsafe fn register_arrow_c_stream(
        &mut self,
        name: impl Into<String>,
        stream: *mut goose_io::ArrowArrayStream,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.into();
        let check = self.memory_table_budget(&name);
        // SAFETY: The caller transfers a valid initialized ArrowArrayStream.
        let (schema, batches) =
            unsafe { goose_io::arrow_ffi::import_arrow_stream_checked(stream, check) }
                .map_err(DataFrameError::from_io)?;
        self.register_memory(name, schema, batches);
        Ok(())
    }

    pub fn register_parquet(
        &mut self,
        name: impl Into<String>,
        paths: Vec<PathBuf>,
    ) -> exn::Result<(), DataFrameError> {
        let locations = paths
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        self.register_parquet_locations(name, locations, self.default_credentials())
    }

    /// Registers a Parquet file or directory, including Hive-partitioned files.
    pub fn register_parquet_dir(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> exn::Result<(), DataFrameError> {
        self.register_parquet_locations(
            name,
            vec![path.as_ref().to_string_lossy().into_owned()],
            self.default_credentials(),
        )
    }

    pub fn register_iceberg(
        &mut self,
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<(), DataFrameError> {
        self.register_iceberg_location(
            name,
            &table_dir.as_ref().to_string_lossy(),
            snapshot_id,
            self.default_credentials(),
        )
    }

    /// Registers a table from a local `.goose` data file or multi-part `.goose` directory dataset.
    pub fn register_goose(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let location = path.as_ref().to_string_lossy().into_owned();
        let credentials = self
            .credentials_for_location(&location)
            .map_err(DataFrameError::from_io)?;
        let source = goose_lakehouse::open_with_format(
            &name_s,
            &location,
            "goose",
            &Default::default(),
            credentials,
            self.format_registry(),
        )
        .map_err(DataFrameError::from_io)?;
        let target = append_target(source.as_ref(), &location, SinkFormat::Goose)
            .map_err(DataFrameError::from_io)?;
        self.register_table_with_sink_target(name_s, source, target);
        Ok(())
    }
}

pub(crate) fn goose_sink_target(
    path: String,
    source: &dyn TableSource,
) -> exn::Result<SinkTableTarget, DataFrameError> {
    let options = source
        .append_options()
        .map_err(DataFrameError::from_io)?
        .unwrap_or_default();
    Ok(SinkTableTarget {
        path,
        format: SinkFormat::Goose,
        partition_by: Vec::new(),
        options,
    })
}

pub(crate) fn infer_storage_ownership(
    source: &dyn TableSource,
    sink: Option<&SinkTableTarget>,
) -> TableStorageOwnership {
    storage_ownership(source.storage(), sink.map(|target| target.path.as_str()))
}

fn storage_ownership(storage: TableStorage<'_>, root: Option<&str>) -> TableStorageOwnership {
    match storage {
        TableStorage::Memory => TableStorageOwnership::Memory,
        TableStorage::Goose(keys)
        | TableStorage::Parquet { keys, .. }
        | TableStorage::Csv(keys)
        | TableStorage::Tsv(keys)
        | TableStorage::Jsonl(keys) => {
            let Some(location) =
                root.filter(|root| goose_lakehouse::is_dedicated_dir_location(root, keys))
            else {
                return TableStorageOwnership::Files {
                    paths: keys.to_vec(),
                };
            };
            let owned = match storage {
                TableStorage::Goose(_) => true,
                TableStorage::Parquet { .. } => {
                    goose_lakehouse::is_parquet_dataset(location, keys).unwrap_or(false)
                }
                _ => goose_lakehouse::is_text_dataset(location, keys, storage.format_name())
                    .unwrap_or(false),
            };
            if !owned {
                return TableStorageOwnership::PinnedOrExternal {
                    reason: "a directory spanning multiple datasets",
                };
            }
            TableStorageOwnership::Directory {
                location: location.to_owned(),
            }
        }
        TableStorage::Iceberg { .. } => match root {
            Some(path) if !path.trim_end_matches('/').ends_with(".json") => {
                TableStorageOwnership::Directory {
                    location: path.to_owned(),
                }
            }
            _ => TableStorageOwnership::PinnedOrExternal {
                reason: "pinned snapshot or external Iceberg tables",
            },
        },
        _ => TableStorageOwnership::PinnedOrExternal {
            reason: "opaque custom TableSource",
        },
    }
}

/// Derives an append target for a table discovered under an attached directory.
pub(crate) fn directory_sink_target(
    table: &crate::context::MountedTable,
) -> exn::Result<Option<SinkTableTarget>, goose_io::IoError> {
    let source = table.source.as_ref();
    let format = match source.storage() {
        TableStorage::Goose(_) => SinkFormat::Goose,
        TableStorage::Iceberg { .. }
            if !table.location.trim_end_matches('/').ends_with(".json") =>
        {
            SinkFormat::Iceberg
        }
        TableStorage::Parquet { keys, .. }
            if goose_lakehouse::is_dedicated_dir_location(&table.location, keys) =>
        {
            SinkFormat::Parquet
        }
        TableStorage::Csv(keys)
            if goose_lakehouse::is_dedicated_dir_location(&table.location, keys) =>
        {
            SinkFormat::Csv
        }
        TableStorage::Jsonl(keys)
            if goose_lakehouse::is_dedicated_dir_location(&table.location, keys) =>
        {
            SinkFormat::Jsonl
        }
        _ => return Ok(None),
    };
    append_target(source, &table.location, format)
}

fn append_target(
    source: &dyn TableSource,
    location: &str,
    format: SinkFormat,
) -> exn::Result<Option<SinkTableTarget>, goose_io::IoError> {
    let mut options = match source.append_options()? {
        Some(options) => options,
        None if matches!(format, SinkFormat::Csv | SinkFormat::Jsonl) => Default::default(),
        None => return Ok(None),
    };
    options
        .normalize_iceberg_write_options()
        .map_err(|e| goose_io::IoError::invalid_sql(e.to_string()))?;
    Ok(Some(SinkTableTarget {
        path: location.to_owned(),
        format,
        partition_by: source.partition_columns(),
        options,
    }))
}

fn same_sink_target(a: &SinkTableTarget, b: &SinkTableTarget) -> bool {
    goose_lakehouse::same_storage_location(&a.path, &b.path)
        && a.format == b.format
        && a.partition_by == b.partition_by
        && a.options == b.options
}

#[cfg(feature = "test-utils")]
impl SessionContext {
    pub fn refresh_shared_catalog_for_test(&mut self, shared: &Self) {
        self.refresh_shared_catalog(shared);
    }

    pub fn catalog_revision_for_test(&self) -> u64 {
        self.catalog_revision
    }

    pub fn storage_revision_for_test(&self) -> u64 {
        self.storage_revision
    }

    pub fn mark_mounted_sink_for_test(&mut self, name: &str, mount: &str) {
        self.sink_origins
            .insert(name.to_owned(), SinkOrigin::Mounted(mount.to_owned()));
    }

    pub fn record_compacted_storage_revisions_for_test(&mut self) -> (usize, usize, u64) {
        for i in 0..=MAX_STORAGE_REVISIONS {
            self.catalog_changed();
            self.storage_revision = self.catalog_revision;
            self.storage_revisions
                .record(format!("export-{i}"), self.storage_revision);
        }
        (
            self.storage_revisions.paths.len(),
            MAX_STORAGE_REVISIONS,
            self.storage_revisions.floor,
        )
    }
}
