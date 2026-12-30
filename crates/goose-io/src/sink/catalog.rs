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

//! Publication of dataset sinks whose table is a generic catalog pointer.
//!
//! The conditional pointer write is the only commit point. New files are complete before it,
//! and files of the previous version are deleted only once it is known to have succeeded.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::CasGenericCatalogWrite;
use goose_ir::ErrorCode;
use goose_ir::Schema;

use crate::IoError;
use crate::OpenDalObjectStore;
use crate::StorageLocation;
use crate::iceberg::s3_cas_catalog::CatalogTablePointer;
use crate::iceberg::s3_cas_catalog::LoadedGenericTable;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::is_remote_uri;
use crate::location::DatasetInventory;
use crate::sink::CommitOutcome;
use crate::sink::DriverSinkOutcome;
use crate::sink::SinkCommitSummary;
use crate::sink::SinkConfig;
use crate::sink::SinkWriteMode;
use crate::sink::dataset::PublishRules;
use crate::sink::lock;
use crate::sink::lock::lock_sink_target;

pub(crate) struct GenericCatalogSink<'a> {
    pub(crate) config: &'a SinkConfig,
    pub(crate) cas: &'a CasGenericCatalogWrite,
    pub(crate) catalog: &'a S3CasCatalogAdapter,
    pub(crate) schema: &'a Schema,
    pub(crate) target: &'a str,
    pub(crate) run_ids: Vec<String>,
}

impl SinkConfig {
    /// The directory a run writes its parts to. An overwrite of a table that owns its
    /// place in the warehouse writes a new version beside the current one, so readers and a
    /// failed commit keep the old files.
    pub(crate) fn write_location(&self, run_id: &str) -> String {
        self.versioned_target(run_id)
            .unwrap_or_else(|| self.target_location())
    }

    pub(crate) fn versioned_target(&self, run_id: &str) -> Option<String> {
        let target = self.versioned_owned_target()?;
        Some(target.next_version(run_id).into())
    }

    /// The catalog namespace directory that holds versioned siblings of this sink, when this
    /// write uses versioned overwrite. Never grants the warehouse root or `_catalog` metadata.
    pub(crate) fn versioned_parent(&self) -> Option<String> {
        let cas = self.cas_generic_catalog.as_ref()?;
        let target = self.versioned_owned_target()?;
        let warehouse = StorageLocation::parse_s3_warehouse(&cas.warehouse).ok()?;
        let parent = StorageLocation::parse(target.parent()?).ok()?;
        let rel = parent.relative_to(&warehouse)?;
        if rel == "_catalog" || rel.starts_with("_catalog/") {
            return None;
        }
        Some(parent.into())
    }

    fn versioned_owned_target(&self) -> Option<StorageLocation> {
        let cas = self.cas_generic_catalog.as_ref()?;
        let base = cas.base.as_ref()?;
        if self.explicit_location
            || self.write_mode != SinkWriteMode::Overwrite
            || self.is_custom()
            || self.is_single_file_target()
        {
            return None;
        }
        let is_cross_format_replace =
            !cas.is_dml_write && !base.format.eq_ignore_ascii_case(self.format.as_str());
        if !is_cross_format_replace
            && !crate::iceberg::s3_cas_catalog::pointer_has_managed_location(&base.properties)
        {
            return None;
        }
        catalog_owned_location(cas, &self.target_location())
    }
}

/// The location of a catalog-managed table directory inside its namespace: strictly below the
/// warehouse root (never under `_catalog`), matching the catalog's namespace parent, and carrying
/// a generated `-<uuid_v4>` directory suffix (ignoring any `-v-<run_id>` version suffix).
/// User-specified `LOCATION` directories lack a catalog-generated UUID suffix and stay in place.
pub(crate) fn catalog_owned_location(
    cas: &CasGenericCatalogWrite,
    location: &str,
) -> Option<StorageLocation> {
    let warehouse = StorageLocation::parse_s3_warehouse(&cas.warehouse).ok()?;
    let location = StorageLocation::parse(location).ok()?;
    let rel = location.relative_to(&warehouse)?;
    if rel == "_catalog" || rel.starts_with("_catalog/") {
        return None;
    }
    let assigned =
        S3CasCatalogAdapter::default_location(&cas.warehouse, &cas.namespace, &cas.name).ok()?;
    let assigned = StorageLocation::parse(&assigned).ok()?;
    let parent = location.parent()?;
    if Some(parent) != assigned.parent() {
        return None;
    }
    let parent_loc = StorageLocation::parse(parent).ok()?;
    let parent_rel = parent_loc.relative_to(&warehouse)?;
    if parent_rel == "_catalog" || parent_rel.starts_with("_catalog/") {
        return None;
    }
    let base = crate::location::strip_version_suffix(location.as_str());
    let leaf = base.rsplit('/').next()?;
    let stem = crate::iceberg::s3_cas_catalog::strip_uuid_v4_suffix(leaf);
    (stem != leaf && !stem.is_empty()).then_some(location)
}

/// The marker that keeps the cleanup of an aborted run away from uploads whose commit may have
/// taken effect.
pub(crate) fn uncertain_run_marker(write_location: &str, run_id: &str) -> String {
    crate::sink::child_uri(
        write_location.trim_end_matches('/'),
        &format!("part-{run_id}"),
    )
}

impl GenericCatalogSink<'_> {
    /// Fails while the statement has published nothing. Later, the outcome says what is known,
    /// and the files of an unpublished commit are already gone.
    pub(crate) fn commit(
        &self,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<CommitOutcome<SinkCommitSummary>, IoError> {
        self.catalog.check_no_local_symlinks(self.target)?;
        let fresh;
        let run_id = match self.run_ids.first() {
            Some(run_id) => run_id,
            None => {
                fresh = crate::sink::new_run_id();
                &fresh
            }
        };
        match self.config.versioned_target(run_id) {
            Some(next) => self.commit_version(&next, run_id, outcomes),
            None => self.commit_in_place(outcomes),
        }
    }

    fn commit_version(
        &self,
        next: &str,
        run_id: &str,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<CommitOutcome<SinkCommitSummary>, IoError> {
        let Self {
            config,
            cas,
            catalog,
            ..
        } = self;
        crate::sink::validate_partition_columns(config, self.schema)?;
        let base = cas.base.as_ref().expect("versioned writes replace a table");
        let current = catalog
            .load_generic_table(&cas.namespace, &cas.name)?
            .filter(|current| current.etag == base.etag)
            .ok_or_else(|| self.conflict("changed since binding"))?;
        let old = StorageLocation::parse(&current.pointer.location)?;
        let mut staged = (*config).clone();
        staged.target_path = PathBuf::from(next);
        config.check_target_write(next)?;

        let remote = is_remote_uri(next);
        // Only directories that BOTH carry the persisted catalog-managed ownership property AND
        // pass strict catalog-owned path checks AND are not referenced by any other table pointer
        // in this catalog belong exclusively to this table and may be deleted after the pointer
        // moves. Registered, shared, or explicit LOCATION paths stay untouched.
        let owned = crate::iceberg::s3_cas_catalog::pointer_has_managed_location(
            &current.pointer.properties,
        ) && catalog_owned_location(cas, old.as_str()).is_some()
            && self.location_exclusively_owned(&old);
        if !remote {
            catalog.check_no_local_symlinks(next)?;
        }
        if owned {
            catalog.check_no_local_symlinks(&current.pointer.location)?;
            crate::validate_dataset_ancestors(old.as_str(), &config.credentials)?;
        }
        let _locks = if remote {
            None
        } else {
            staged.target_path = crate::local_path_from_location(next)?;
            let mut local = (*config).clone();
            local.target_path = crate::absolute_local_path(self.target)?;
            let next_path = crate::absolute_local_path(next)?;
            // Acquire locks in canonical resolved path order across `(target, old, next)` so
            // path aliases (such as symlinked system prefixes) cannot invert lock order and
            // deadlock. Unowned or remote `old` paths are never locked locally.
            let mut lock_order = BTreeMap::new();
            if owned && !old.is_remote() {
                let old_path = crate::absolute_local_path(old.as_str())?;
                lock_order.insert(crate::LocalPathPolicy::resolve_path(&old_path)?, false);
            }
            lock_order.insert(crate::LocalPathPolicy::resolve_path(&next_path)?, false);
            lock_order.insert(
                crate::LocalPathPolicy::resolve_path(&local.target_path)?,
                true,
            );
            let mut guards = Vec::with_capacity(lock_order.len());
            for (canonical_path, is_dataset_target) in lock_order {
                if is_dataset_target {
                    guards.push(lock::lock_dataset_target(&local, &outcomes)?);
                } else {
                    guards.push(lock_sink_target(&canonical_path)?);
                }
            }
            Some(guards)
        };
        // Snapshot the replaced directory's validated file inventory before the pointer swap so
        // post-commit cleanup deletes only files verified owned before CAS.
        let old_inventory = if owned {
            Some(DatasetInventory::validate(
                old.as_str(),
                &current.pointer.format,
                &config.credentials,
            )?)
        } else {
            None
        };
        if !remote && staged.target_path.symlink_metadata().is_ok() {
            exn::bail!(self.conflict("has a leftover directory of this run"));
        }

        let files =
            crate::sink::collect_and_validate_staged_files(config, self.target, next, outcomes)?;
        let rules = PublishRules {
            keep_existing: true,
            declared: None,
            staged_layouts: &[],
        };
        let published = crate::sink::publish_dataset(&staged, next, self.schema, files, rules);
        let run_outputs = published
            .as_ref()
            .ok()
            .map(|summary| (summary.target_path.clone(), output_keys(summary)));
        let written = published
            .and_then(|summary| self.remove_strays(next, run_id, &summary).map(|()| summary));
        let outcome = match written {
            Ok(summary) => if cas.is_dml_write {
                catalog.repoint_generic_table_outcome(&current, next, &config.write_origin)
            } else {
                catalog.publish_generic_sink_outcome(
                    cas,
                    config.format.as_str(),
                    next,
                    Some(self.schema),
                    &config.partition_by,
                    &config.table_properties,
                    true,
                    true,
                    &config.write_origin,
                )
            }
            .map(|()| summary),
            Err(error) => CommitOutcome::NotCommitted(error),
        };
        match &outcome {
            CommitOutcome::Committed(_) => {
                // Re-check exclusive ownership after CAS so a concurrent `REGISTER TABLE` sharing
                // `old` never loses its underlying files when this table advances to `next`.
                if let Some(old_inventory) = old_inventory
                    && self.location_exclusively_owned(&old)
                    && let Err(error) = old_inventory.delete(&config.credentials)
                {
                    log::warn!("Failed to remove a replaced table version: {error}");
                }
                if !old.is_remote() {
                    crate::location::invalidate_local_snapshots(old.as_str());
                }
                crate::caching::invalidate_process_cache_version(old.as_str());
                crate::caching::invalidate_process_cache_version_prefix(old.as_str());
            }
            CommitOutcome::NotCommitted(_) => {
                if let Some((target_path, outputs)) = &run_outputs {
                    // Delete only the verified files published by this run; never re-list `next`
                    // or touch any concurrent bystander/foreign objects.
                    self.remove_published_files(next, target_path, outputs, false);
                } else if remote {
                    crate::sink::sweep_uncommitted_remote_run_objects(
                        config,
                        run_id,
                        &BTreeSet::new(),
                    );
                }
                // On local publication failure before verified `run_outputs` exist, rely on
                // staging cleanup rather than re-listing `next`, which could delete a concurrent
                // dataset.
            }
            CommitOutcome::Unknown(_) => self.retain(next, Some(run_id)),
        }
        Ok(outcome)
    }

    /// Returns `true` only when no other catalog table pointer references `location` (or a nested
    /// or enclosing path). Fails closed (`false`) if catalog enumeration or pointer loading fails.
    fn location_exclusively_owned(&self, location: &StorageLocation) -> bool {
        let Ok(tables) = self.catalog.list_all_tables() else {
            return false;
        };
        let unique: BTreeSet<(Vec<String>, String)> = tables.into_iter().collect();
        for (namespace, name) in unique {
            if namespace == self.cas.namespace && name == self.cas.name {
                continue;
            }
            let Ok(pointer) = self.catalog.load_table_pointer(&namespace, &name) else {
                return false;
            };
            let Some((_, pointer)) = pointer else {
                continue;
            };
            let other = match &pointer {
                CatalogTablePointer::Generic(ptr) => ptr.location.as_str(),
                CatalogTablePointer::Iceberg(ptr) => ptr.metadata_location.as_str(),
            };
            if crate::same_storage_location(other, location.as_str()) {
                return false;
            }
            let Ok(other_loc) = StorageLocation::parse(other) else {
                return false;
            };
            if other_loc == *location
                || other_loc.relative_to(location).is_some()
                || location.relative_to(&other_loc).is_some()
            {
                return false;
            }
        }
        true
    }

    /// Verifies that every expected output of this run is present in the new `-v-<run_id>`
    /// directory before CAS, and removes any leftover objects from earlier failed attempts of this
    /// run. Any missing expected output or pre-existing object that does not belong to `run_id`
    /// fails closed before the pointer moves.
    fn remove_strays(
        &self,
        next: &str,
        run_id: &str,
        summary: &SinkCommitSummary,
    ) -> exn::Result<(), IoError> {
        if !is_remote_uri(next) || !next.ends_with(&format!("-v-{run_id}")) {
            return Ok(());
        }
        let expected = output_keys(summary);
        let inventory = DatasetInventory::validate(
            next,
            self.config.format.as_str(),
            &self.config.credentials,
        )?;
        let listed: BTreeSet<&str> = inventory.files().iter().map(String::as_str).collect();
        if expected.iter().any(|key| !listed.contains(key.as_str())) {
            exn::bail!(
                self.conflict("is missing expected output files in the new version directory")
            );
        }
        let strays = inventory.without(&expected);
        if strays.files().is_empty() {
            return Ok(());
        }
        if strays
            .files()
            .iter()
            .any(|key| !is_run_part_key(key, run_id))
        {
            exn::bail!(self.conflict("has unexpected existing files in the new version directory"));
        }
        strays.delete(&self.config.credentials).map(drop)
    }

    fn commit_in_place(
        &self,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<CommitOutcome<SinkCommitSummary>, IoError> {
        let Self {
            config,
            cas,
            catalog,
            target,
            ..
        } = self;
        let remote = is_remote_uri(target);
        let custom = config.is_custom();
        let single_file = config.is_single_file_target();
        let create = cas.base.is_none() && !cas.is_dml_write;
        let mut local = (*config).clone();
        let _lock = if remote || custom {
            None
        } else {
            local.target_path = crate::absolute_local_path(target)?;
            Some(lock::lock_dataset_target(&local, &outcomes)?)
        };
        let mut declared = None;
        if cas.is_dml_write {
            let current = self.check_current_location()?;
            declared = crate::generic_pointer_declared_schema(&current.pointer)?;
        }
        // Files that are already there may belong to a table another writer is creating at the
        // same location, so they stay until this writer owns the name.
        let keep_existing =
            create && !custom && !single_file && config.write_mode == SinkWriteMode::Overwrite;
        let superseded = keep_existing
            .then(|| {
                DatasetInventory::validate(target, config.format.as_str(), &config.credentials)
            })
            .transpose()?;

        let summary = if custom {
            crate::sink::commit_custom(config, self.schema, target, outcomes)?
        } else {
            crate::sink::validate_partition_columns(config, self.schema)?;
            let staged_layouts = crate::sink::collect_staged_layouts(config, &outcomes)?;
            let files =
                crate::sink::collect_and_validate_staged_files(config, target, target, outcomes)?;
            let rules = PublishRules {
                keep_existing,
                declared: declared.as_ref(),
                staged_layouts: &staged_layouts,
            };
            crate::sink::publish_dataset(&local, target, self.schema, files, rules)?
        };
        let outcome = if cas.is_dml_write {
            match self.check_current_location() {
                Ok(_) => CommitOutcome::Committed(()),
                Err(error) if error.code == ErrorCode::CasConflict => {
                    CommitOutcome::NotCommitted(error)
                }
                Err(error) => CommitOutcome::Unknown(
                    crate::iceberg::s3_cas_catalog::ensure_commit_unknown(error),
                ),
            }
        } else {
            // Preserve absent managed ownership when reusing an existing location (for example,
            // an implicit same-format `CREATE OR REPLACE` on a registered or explicit-location
            // UUID-shaped directory).
            let managed_location = !config.explicit_location
                && catalog_owned_location(cas, target).is_some()
                && cas.base.as_ref().is_none_or(|base| {
                    crate::iceberg::s3_cas_catalog::pointer_has_managed_location(&base.properties)
                });
            catalog.publish_generic_sink_outcome(
                cas,
                config.format.as_str(),
                target,
                Some(self.schema),
                &config.partition_by,
                &config.table_properties,
                false,
                managed_location,
                &config.write_origin,
            )
        };
        match &outcome {
            CommitOutcome::Committed(()) => {
                if let Some(superseded) = superseded
                    && let Err(error) = superseded
                        .without(&output_keys(&summary))
                        .delete(&config.credentials)
                {
                    log::warn!("Failed to remove files a new table replaced: {error}");
                }
            }
            CommitOutcome::NotCommitted(_) => {
                // An overwritten single file may already be the file of the winning table.
                let created_files = if single_file {
                    create && config.write_mode == SinkWriteMode::ErrorIfExists
                } else {
                    create || config.write_mode == SinkWriteMode::Append
                };
                if !custom && created_files {
                    self.remove_outputs(&summary, single_file);
                } else if !custom && remote {
                    // An in-place overwrite already replaced existing files in `target`; retain
                    // the newly published outputs so abort cleanup cannot wipe a concurrently
                    // renamed table.
                    self.retain(target, None);
                }
            }
            CommitOutcome::Unknown(_) => self.retain(target, None),
        }
        Ok(outcome.map(|()| summary))
    }

    /// Checks that the table still stores its files in the directory this statement was bound to.
    fn check_current_location(&self) -> exn::Result<LoadedGenericTable, IoError> {
        self.catalog.preflight_generic_sink(
            self.cas,
            &self.config.table_properties,
            &self.config.write_origin,
        )?;
        self.catalog
            .load_generic_table(&self.cas.namespace, &self.cas.name)?
            .filter(|table| crate::same_storage_location(&table.pointer.location, self.target))
            .ok_or_else(|| self.conflict("was replaced during write").into())
    }

    fn remove_outputs(&self, summary: &SinkCommitSummary, single_file: bool) {
        self.remove_published_files(
            self.target,
            &summary.target_path,
            &output_keys(summary),
            single_file,
        );
    }

    fn remove_published_files(
        &self,
        location: &str,
        target_path: &Path,
        outputs: &BTreeSet<String>,
        single_file: bool,
    ) {
        let files: Vec<String> = outputs.iter().cloned().collect();
        if is_remote_uri(location) {
            if let Ok(store) =
                OpenDalObjectStore::from_uri(location, self.config.credentials.clone())
            {
                let _ = lock::delete_remote_objects(&store, &files, true);
            }
            return;
        }
        for file in &files {
            let _ = std::fs::remove_file(file);
        }
        if single_file {
            return;
        }
        for file in &files {
            for dir in Path::new(file)
                .ancestors()
                .skip(1)
                .take_while(|dir| dir.starts_with(target_path))
            {
                // Fails on a directory that is not empty, which then stays.
                if std::fs::remove_dir(dir).is_err() {
                    break;
                }
            }
        }
    }

    fn retain(&self, write_location: &str, active_run_id: Option<&str>) {
        let io = crate::object_store::ambient_io();
        self.retain_in(&io, write_location, active_run_id);
    }

    pub(crate) fn retain_in(
        &self,
        context: &crate::IoGlobalContext,
        write_location: &str,
        active_run_id: Option<&str>,
    ) {
        if is_remote_uri(write_location) {
            let mut retained_any = false;
            for run_id in self.run_ids.iter().map(String::as_str).chain(active_run_id) {
                context.retain_uncertain_prefix(&uncertain_run_marker(write_location, run_id));
                retained_any = true;
            }
            if !retained_any {
                context.retain_uncertain_prefix(write_location.trim_end_matches('/'));
            }
        }
    }

    fn conflict(&self, what: &str) -> IoError {
        IoError::cas_conflict(format!(
            "Catalog table '{}.{}' {what}",
            self.cas.namespace.join("."),
            self.cas.name
        ))
    }
}

fn is_run_part_key(key: &str, run_id: &str) -> bool {
    let leaf = key.rsplit('/').next().unwrap_or(key);
    leaf.starts_with(&format!("part-{run_id}-"))
}

fn output_keys(summary: &SinkCommitSummary) -> BTreeSet<String> {
    summary
        .output_files
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect()
}
