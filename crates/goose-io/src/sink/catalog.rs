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

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::CasGenericCatalogWrite;
use goose_ir::ErrorCode;
use goose_ir::Schema;

use super::CommitOutcome;
use super::DriverSinkOutcome;
use super::SinkCommitSummary;
use super::SinkConfig;
use super::SinkWriteMode;
use super::dataset::PublishRules;
use super::lock;
use super::lock::lock_sink_target;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::StorageLocation;
use crate::iceberg::s3_cas_catalog::LoadedGenericTable;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::is_remote_uri;
use crate::location::DatasetInventory;

pub(super) struct GenericCatalogSink<'a> {
    pub(super) config: &'a SinkConfig,
    pub(super) cas: &'a CasGenericCatalogWrite,
    pub(super) catalog: &'a S3CasCatalogAdapter,
    pub(super) schema: &'a Schema,
    pub(super) target: &'a str,
    pub(super) run_ids: Vec<String>,
}

impl SinkConfig {
    /// The directory a run writes its parts to. An overwrite of a table that owns its
    /// place in the warehouse writes a new version beside the current one, so readers and a
    /// failed commit keep the old files.
    pub(crate) fn write_location(&self, run_id: &str) -> String {
        self.versioned_target(run_id)
            .unwrap_or_else(|| self.target_location())
    }

    pub(super) fn versioned_target(&self, run_id: &str) -> Option<String> {
        let cas = self.cas_generic_catalog.as_ref()?;
        if cas.base.is_none()
            || self.write_mode != SinkWriteMode::Overwrite
            || self.is_custom()
            || self.is_single_file_target()
        {
            return None;
        }
        let target = catalog_owned_location(cas, &self.target_location())?;
        Some(target.next_version(run_id).into())
    }
}

/// The location of a table that lies in the directory its catalog gives the namespace. Any other
/// directory was chosen by a person, also inside the warehouse, so its table stays there.
pub(crate) fn catalog_owned_location(
    cas: &CasGenericCatalogWrite,
    location: &str,
) -> Option<StorageLocation> {
    let location = StorageLocation::parse(location).ok()?;
    let assigned =
        S3CasCatalogAdapter::default_location(&cas.warehouse, &cas.namespace, &cas.name).ok()?;
    let assigned = StorageLocation::parse(&assigned).ok()?;
    let parent = location.parent()?;
    (Some(parent) == assigned.parent()).then_some(location)
}

/// The marker that keeps the cleanup of an aborted run away from uploads whose commit may have
/// taken effect.
pub(super) fn uncertain_run_marker(write_location: &str, run_id: &str) -> String {
    super::child_uri(
        write_location.trim_end_matches('/'),
        &format!("part-{run_id}"),
    )
}

impl GenericCatalogSink<'_> {
    /// Fails while the statement has published nothing. Later, the outcome says what is known,
    /// and the files of an unpublished commit are already gone.
    pub(super) fn commit(
        &self,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<CommitOutcome<SinkCommitSummary>, IoError> {
        let fresh;
        let run_id = match self.run_ids.first() {
            Some(run_id) => run_id,
            None => {
                fresh = super::new_run_id();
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
        super::validate_partition_columns(config, self.schema)?;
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
        let _locks = if remote {
            None
        } else {
            staged.target_path = crate::local_path_from_location(next)?;
            let mut local = (*config).clone();
            local.target_path = crate::absolute_local_path(self.target)?;
            let old_path = crate::absolute_local_path(old.as_str())?;
            let next_path = crate::absolute_local_path(next)?;
            // Acquire locks in canonical path order across `(target, old, next)` so concurrent
            // writers referencing different versioned directories can never deadlock. Appends hold
            // the lock of the current directory (`old_path`), so none can slip between this check
            // and the pointer change.
            let mut paths = BTreeSet::new();
            paths.insert(local.target_path.clone());
            paths.insert(old_path);
            paths.insert(next_path);
            let mut guards = Vec::with_capacity(paths.len());
            for path in paths {
                if path == local.target_path {
                    guards.push(lock::lock_dataset_target(&local)?);
                } else {
                    guards.push(lock_sink_target(&path)?);
                }
            }
            Some(guards)
        };
        // Files outside the warehouse belong to someone else and are never deleted.
        let owned = catalog.check_warehouse_child(&old).is_ok();
        let inventory = || {
            DatasetInventory::validate(old.as_str(), &current.pointer.format, &config.credentials)
        };
        if owned {
            catalog.check_no_local_symlinks(&current.pointer.location)?;
            inventory()?;
        }
        if !remote && staged.target_path.symlink_metadata().is_ok() {
            exn::bail!(self.conflict("has a leftover directory of this run"));
        }

        let files = super::collect_and_validate_staged_files(config, self.target, next, outcomes)?;
        let rules = PublishRules {
            keep_existing: true,
            declared: None,
            staged_layouts: &[],
        };
        let written = super::publish_dataset(&staged, next, self.schema, files, rules)
            .and_then(|summary| self.remove_strays(next, &summary).map(|()| summary));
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
                    &config.write_origin,
                )
            }
            .map(|()| summary),
            Err(error) => CommitOutcome::NotCommitted(error),
        };
        match &outcome {
            CommitOutcome::Committed(_) => {
                if owned {
                    let removed = inventory().and_then(|files| files.delete(&config.credentials));
                    if let Err(error) = removed {
                        log::warn!("Failed to remove a replaced table version: {error}");
                    }
                }
                crate::caching::invalidate_process_cache_version_prefix(old.as_str());
            }
            CommitOutcome::NotCommitted(_) => {
                let removed =
                    DatasetInventory::validate(next, config.format.as_str(), &config.credentials)
                        .and_then(|files| files.delete(&config.credentials));
                if let Err(error) = removed {
                    log::warn!("Failed to remove an unpublished table version: {error}");
                }
            }
            CommitOutcome::Unknown(_) => self.retain(next, Some(run_id)),
        }
        Ok(outcome)
    }

    /// A failed attempt of this run may have left objects in the new version. They would become
    /// table rows once the pointer names the directory.
    fn remove_strays(&self, next: &str, summary: &SinkCommitSummary) -> exn::Result<(), IoError> {
        if !is_remote_uri(next) {
            return Ok(());
        }
        DatasetInventory::validate(next, self.config.format.as_str(), &self.config.credentials)?
            .without(&output_keys(summary))
            .delete(&self.config.credentials)
            .map(drop)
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
            Some(lock::lock_dataset_target(&local)?)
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
            super::commit_custom(config, self.schema, target, outcomes)?
        } else {
            super::validate_partition_columns(config, self.schema)?;
            let staged_layouts = super::collect_staged_layouts(config, &outcomes)?;
            let files = super::collect_and_validate_staged_files(config, target, target, outcomes)?;
            let rules = PublishRules {
                keep_existing,
                declared: declared.as_ref(),
                staged_layouts: &staged_layouts,
            };
            super::publish_dataset(&local, target, self.schema, files, rules)?
        };
        let outcome = if cas.is_dml_write {
            match self.check_current_location() {
                Ok(_) => CommitOutcome::Committed(()),
                Err(error) if error.code == ErrorCode::CasConflict => {
                    CommitOutcome::NotCommitted(error)
                }
                Err(error) => CommitOutcome::Unknown(error),
            }
        } else {
            catalog.publish_generic_sink_outcome(
                cas,
                config.format.as_str(),
                target,
                Some(self.schema),
                &config.partition_by,
                &config.table_properties,
                false,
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
        let files: Vec<String> = output_keys(summary).into_iter().collect();
        if is_remote_uri(self.target) {
            if let Ok(store) =
                OpenDalObjectStore::from_uri(self.target, self.config.credentials.clone())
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
                .take_while(|dir| dir.starts_with(&summary.target_path))
            {
                // Fails on a directory that is not empty, which then stays.
                if std::fs::remove_dir(dir).is_err() {
                    break;
                }
            }
        }
    }

    fn retain(&self, write_location: &str, active_run_id: Option<&str>) {
        if is_remote_uri(write_location) {
            let context = crate::IoGlobalContext::current();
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

fn output_keys(summary: &SinkCommitSummary) -> BTreeSet<String> {
    summary
        .output_files
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect()
}
