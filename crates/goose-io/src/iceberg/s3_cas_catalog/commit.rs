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

//! Optimistic commit handle and rebase validation for `S3CasCatalog`.

use std::sync::Arc;

use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_spec::TableMetadata;
use goose_ir::CommitPrecondition;
use goose_ir::ErrorCode;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use crate::CommitOutcome;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::StorageLocation;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogRebasePolicy;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::build_ident;
use crate::iceberg::s3_cas_catalog::errors::ensure_commit_unknown;
use crate::iceberg::s3_cas_catalog::map_cas_error;
use crate::iceberg::writer::prepare::advanced_by_pure_replace;
use crate::iceberg::writer::prepare::find_idempotent_snapshot;
use crate::iceberg::writer::prepare::is_pure_replace_chain;

pub(crate) struct S3CasCommit {
    catalog: S3CasCatalogAdapter,
    namespace: Vec<String>,
    name: String,
    previous: Option<LoadedTable>,
    write_origin: WriteOriginWire,
    /// Whether the table changed between binding and opening.
    stale: bool,
}

impl S3CasCommit {
    /// Loads the table a write is bound to. A table that changed since binding conflicts
    /// unless `policy` allows rebasing or idempotent replay on the newer revision.
    pub(crate) fn open(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        policy: CatalogRebasePolicy<'_>,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(target, location, credentials, policy, true)
    }

    /// Loads the table a metadata change is bound to. Concurrent schema or partition edits on
    /// the same table may be rebased; a dropped or replaced table is final.
    pub(crate) fn open_altered(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(
            target,
            location,
            credentials,
            CatalogRebasePolicy {
                same_layout: true,
                ..CatalogRebasePolicy::STRICT
            },
            false,
        )
    }

    fn open_inner(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        policy: CatalogRebasePolicy<'_>,
        same_layout: bool,
    ) -> exn::Result<Self, IoError> {
        let catalog = S3CasCatalogAdapter::open(&target.warehouse, credentials.clone())?;
        let canonical = StorageLocation::parse_s3_warehouse(location)?;
        catalog.check_warehouse_child(&canonical)?;
        let previous = catalog.load_table(&target.namespace, &target.name)?;
        let mut stale = false;
        let matches = match (&previous, &target.base) {
            (None, None) => true,
            (Some(loaded), None) => {
                let at_target = canonical.matches(table_location(loaded));
                if at_target
                    && let Some(key) = policy.idempotency_key
                    && find_idempotent_snapshot(&goose_metadata(loaded)?, key).is_some()
                {
                    stale = true;
                    true
                } else {
                    false
                }
            }
            (Some(loaded), Some((expected_etag, expected_meta))) => {
                let at_target = canonical.matches(table_location(loaded));
                let current = loaded.etag == *expected_etag
                    && loaded.pointer.metadata_location == *expected_meta;
                let may_inspect = policy.same_layout
                    || policy.idempotency_key.is_some()
                    || matches!(
                        policy.expected_snapshot,
                        CommitPrecondition::RequireVersion(_)
                    );
                if at_target && !current && may_inspect {
                    // The binding names a revision. Its metadata file identifies the table.
                    let bound = catalog
                        .load_goose_metadata(expected_meta)
                        .map_err(|error| {
                            error.raise(IoError::cas_conflict(
                                "Iceberg catalog table changed since binding and its bound \
                                 revision is unavailable",
                            ))
                        })?;
                    let latest = goose_metadata(loaded)?;
                    let same_table = bound.table_uuid == latest.table_uuid
                        && crate::same_storage_location(&bound.location, &latest.location);
                    let idempotent_match = same_table
                        && policy
                            .idempotency_key
                            .is_some_and(|key| find_idempotent_snapshot(&latest, key).is_some());
                    if idempotent_match {
                        stale = true;
                    } else if policy.same_layout {
                        if same_layout {
                            check_rebase(&bound, &latest)?;
                        } else if !same_table {
                            exn::bail!(IoError::cas_conflict(
                                "Iceberg catalog table was replaced during the write"
                            ));
                        }
                        stale = true;
                    } else if let CommitPrecondition::RequireVersion(expected_id) =
                        policy.expected_snapshot
                    {
                        check_rebase(&bound, &latest)?;
                        let bound_pure_replace = bound
                            .current_snapshot_id
                            .filter(|&id| id >= 0)
                            .is_some_and(|bound_id| is_pure_replace_chain(&latest, bound_id));
                        if bound_pure_replace && is_pure_replace_chain(&latest, expected_id) {
                            stale = true;
                        }
                    }
                }
                at_target && (current || stale)
            }
            _ => false,
        };
        if !matches {
            if policy.expected_snapshot.is_checked() {
                match &previous {
                    Some(loaded) => {
                        let at_target = canonical.matches(table_location(loaded));
                        if at_target && let Ok(latest) = goose_metadata(loaded) {
                            crate::iceberg::writer::prepare::validate_expected_snapshot_id(
                                Some(&latest),
                                policy.expected_snapshot,
                            )?;
                        }
                    }
                    None => {
                        crate::iceberg::writer::prepare::validate_expected_snapshot_id(
                            None,
                            policy.expected_snapshot,
                        )?;
                    }
                }
            }
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog table changed since binding"
            ));
        }
        Ok(Self {
            catalog,
            namespace: target.namespace.clone(),
            name: target.name.clone(),
            previous,
            write_origin: WriteOriginWire::Adhoc,
            stale,
        })
    }

    /// Whether a replayed statement could already have published its files.
    pub(crate) fn is_stale(&self) -> bool {
        self.stale
    }

    pub(crate) fn with_write_origin(mut self, origin: &WriteOriginWire) -> Self {
        self.write_origin = origin.clone();
        self
    }

    /// Replaces the base revision after a conflict, even if its columns changed. A dropped or
    /// recreated table is final.
    pub(crate) fn reload_altered(&mut self) -> exn::Result<(), IoError> {
        let latest = self.catalog.load_table(&self.namespace, &self.name)?;
        let uuid = |table: &Option<LoadedTable>| {
            let table = table.as_ref()?;
            Some(table.metadata.json()["table-uuid"].clone())
        };
        if latest.is_none() || uuid(&latest) != uuid(&self.previous) {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg table '{}.{}' was dropped or replaced during the write",
                self.namespace.join("."),
                self.name
            )));
        }
        self.previous = latest;
        self.stale = true;
        Ok(())
    }

    pub(crate) fn existing(
        &self,
    ) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
        self.previous
            .as_ref()
            .map(|loaded| {
                let meta = goose_metadata(loaded)?;
                Ok((
                    loaded.pointer.metadata_version,
                    loaded.pointer.metadata_location.clone(),
                    meta,
                ))
            })
            .transpose()
    }

    /// Loads the latest catalog revision of this table (verifying table identity if a prior
    /// revision was loaded) without mutating `self.previous`.
    pub(crate) fn load_latest_existing(
        &self,
    ) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
        let Some(latest) = self.catalog.load_table(&self.namespace, &self.name)? else {
            return Ok(None);
        };
        if let Some(previous) = &self.previous
            && previous.metadata.json()["table-uuid"] != latest.metadata.json()["table-uuid"]
        {
            return Ok(None);
        }
        let meta = goose_metadata(&latest)?;
        Ok(Some((
            latest.pointer.metadata_version,
            latest.pointer.metadata_location,
            meta,
        )))
    }

    /// Replaces the base revision after a conflict. A dropped, recreated or altered table is
    /// final.
    pub(crate) fn reload(&mut self) -> exn::Result<(), IoError> {
        let latest = self.catalog.load_table(&self.namespace, &self.name)?;
        let (Some(previous), Some(current)) = (&self.previous, &latest) else {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg table '{}.{}' was created or dropped during the write",
                self.namespace.join("."),
                self.name
            )));
        };
        check_rebase(&goose_metadata(previous)?, &goose_metadata(current)?)?;
        self.previous = latest;
        self.stale = true;
        Ok(())
    }

    /// Replaces the base revision after a conflict iff the catalog head strictly advanced past
    /// `prev_head` exclusively via pure physical `replace` compaction with unchanged layout.
    pub(crate) fn reload_if_pure_replace(
        &mut self,
        expected_id: i64,
        prev_head: Option<i64>,
    ) -> exn::Result<bool, IoError> {
        let latest = self.catalog.load_table(&self.namespace, &self.name)?;
        let (Some(previous), Some(current)) = (&self.previous, &latest) else {
            return Ok(false);
        };
        let prev_meta = goose_metadata(previous)?;
        let latest_meta = goose_metadata(current)?;
        if check_rebase(&prev_meta, &latest_meta).is_err()
            || !advanced_by_pure_replace(&latest_meta, expected_id, prev_head)
        {
            return Ok(false);
        }
        self.previous = latest;
        self.stale = true;
        Ok(true)
    }

    /// Publishes `bytes`, and on an error reads the pointer again to decide what happened. The
    /// new snapshot identifies the commit. A commit without one is identified by its metadata.
    pub(crate) fn publish_outcome(
        &self,
        bytes: Vec<u8>,
        snapshot_id: Option<i64>,
    ) -> CommitOutcome<String> {
        let before = build_ident(&self.namespace, &self.name)
            .ok()
            .map(|ident| (ident.clone(), self.catalog.pointer_write_count(&ident)));
        let error = match self.publish(bytes.clone()) {
            Ok(location) => return CommitOutcome::Committed(location),
            Err(error) => error,
        };
        let pointer_attempted =
            before.is_none_or(|(ident, count)| self.catalog.pointer_write_count(&ident) != count);
        if !pointer_attempted {
            return CommitOutcome::NotCommitted(error);
        }
        let Ok(latest) = self.catalog.load_table(&self.namespace, &self.name) else {
            return CommitOutcome::Unknown(ensure_commit_unknown(error));
        };
        let uuid = |table: &LoadedTable| table.metadata.json()["table-uuid"].clone();
        if let Some(latest) = &latest {
            let landed = match snapshot_id {
                Some(id) => latest.metadata.snapshots().contains_key(&id),
                None => TableMetadata::parse(&bytes)
                    .is_ok_and(|next| next.json() == latest.metadata.json()),
            };
            if landed {
                return CommitOutcome::Committed(latest.pointer.metadata_location.clone());
            }
        }
        match (&self.previous, &latest, error.code) {
            // Any non-conflict error after the pointer write was attempted leaves commit status
            // uncertain.
            (_, _, code) if code != ErrorCode::CasConflict => {
                CommitOutcome::Unknown(ensure_commit_unknown(error))
            }
            (Some(previous), Some(latest), _) if uuid(previous) == uuid(latest) => {
                CommitOutcome::NotCommitted(error)
            }
            (None, Some(latest), _)
                if TableMetadata::parse(&bytes)
                    .is_ok_and(|next| next.json()["table-uuid"] != uuid(latest)) =>
            {
                CommitOutcome::NotCommitted(error)
            }
            (Some(_), Some(_), _) => CommitOutcome::Unknown(error),
            _ => CommitOutcome::Unknown(ensure_commit_unknown(error)),
        }
    }

    pub(crate) fn publish(&self, bytes: Vec<u8>) -> exn::Result<String, IoError> {
        let next = TableMetadata::parse(&bytes).map_err(map_cas_error)?;
        let metadata_location = match &self.previous {
            Some(loaded) => {
                // Replayed or rebased writes may reference worker files that an earlier attempt
                // already published; enforce full history validation to reject duplicate live
                // files.
                let committed = self.catalog.commit_table_from_loaded_with_options(
                    &self.namespace,
                    &self.name,
                    loaded,
                    &next,
                    &self.write_origin,
                    self.stale,
                )?;
                committed.pointer.metadata_location
            }
            None => {
                self.catalog.ensure_namespace_path(&self.namespace)?;
                self.catalog
                    .create_table_with_origin(
                        &self.namespace,
                        &self.name,
                        &next,
                        &self.write_origin,
                    )?
                    .pointer
                    .metadata_location
            }
        };
        Ok(metadata_location)
    }
}

pub(crate) fn goose_metadata(loaded: &LoadedTable) -> exn::Result<IcebergTableMetadata, IoError> {
    let raw = std::str::from_utf8(&loaded.raw_metadata).map_err(|e| {
        IoError::data_corruption(format!(
            "Iceberg TableMetadata {} is not UTF-8: {e}",
            crate::redact_uri(&loaded.pointer.metadata_location)
        ))
    })?;
    IcebergTableMetadata::parse_and_validate(raw, &loaded.pointer.metadata_location)
}

/// Data files staged for the revision `bound` can join `latest` only in the same table with the
/// same columns. Their field IDs and statistics refer to the bound schema.
fn check_rebase(
    bound: &IcebergTableMetadata,
    latest: &IcebergTableMetadata,
) -> exn::Result<(), IoError> {
    if bound.table_uuid != latest.table_uuid
        || !crate::same_storage_location(&bound.location, &latest.location)
    {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table was replaced during the write"
        ));
    }
    let (before, after) = (bound.current_schema()?, latest.current_schema()?);
    let unchanged = before.fields.len() == after.fields.len()
        && before.fields.iter().zip(&after.fields).all(|(a, b)| {
            a.id == b.id
                && a.name == b.name
                && a.field_type == b.field_type
                && a.required == b.required
        });
    if !unchanged {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table schema changed during the write"
        ));
    }
    let same_spec = bound.default_spec_id == latest.default_spec_id
        && match (
            bound.active_partition_spec()?,
            latest.active_partition_spec()?,
        ) {
            (None, None) => true,
            (Some(before), Some(after)) => {
                before.fields.len() == after.fields.len()
                    && before.fields.iter().zip(&after.fields).all(|(a, b)| {
                        a.source_id == b.source_id
                            && a.source_ids == b.source_ids
                            && a.field_id == b.field_id
                            && a.name == b.name
                            && a.transform == b.transform
                    })
            }
            _ => false,
        };
    if !same_spec {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table partition spec changed during the write"
        ));
    }
    if latest.last_sequence_number < bound.last_sequence_number {
        exn::bail!(IoError::data_corruption(
            "Iceberg catalog table sequence number moved backwards"
        ));
    }
    Ok(())
}

pub(crate) fn pinned_write_metadata(
    root: &str,
    metadata: &str,
    kind: IcebergCatalogKind,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergTableMetadata, IoError> {
    let path = if kind == IcebergCatalogKind::Rest {
        // The catalog names its metadata files and may keep them on any storage service.
        metadata.to_owned()
    } else {
        let path = StorageLocation::parse_s3_warehouse(metadata)?;
        check_metadata_location(&StorageLocation::parse_s3_warehouse(root)?, &path)?;
        path.into()
    };
    credentials.location_policy().check_read_path(&path)?;
    if crate::is_remote_uri(&path) {
        let store: Arc<dyn crate::ObjectStore> =
            Arc::new(OpenDalObjectStore::with_credentials(credentials.clone()));
        IcebergTableMetadata::load_from_store(&store, &path)
    } else {
        IcebergTableMetadata::load_from_file(&crate::local_path_from_location(&path)?)
    }
}

pub(crate) fn check_metadata_location(
    root: &StorageLocation,
    location: &StorageLocation,
) -> exn::Result<(), IoError> {
    let inside_metadata = location
        .relative_to(root)
        .and_then(|path| path.strip_prefix("metadata/"))
        .is_some_and(|name| !name.is_empty());
    if !inside_metadata || !location.as_str().ends_with(".metadata.json") {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata file is outside the table metadata directory"
        ));
    }
    Ok(())
}

fn table_location(table: &LoadedTable) -> &str {
    table
        .metadata
        .json()
        .get("location")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
}
