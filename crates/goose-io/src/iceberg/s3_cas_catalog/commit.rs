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

use std::path::Path;
use std::sync::Arc;

use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_spec::TableMetadata;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use super::S3CasCatalogAdapter;
use super::canonical_s3_warehouse;
use super::map_cas_error;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::IcebergTableMetadata;

pub(crate) struct S3CasCommit {
    catalog: S3CasCatalogAdapter,
    namespace: Vec<String>,
    name: String,
    previous: Option<LoadedTable>,
    write_origin: WriteOriginWire,
    /// Whether the table changed between binding and opening.
    stale: bool,
}

/// Whether the catalog holds a snapshot whose publication reported a conflict.
pub(crate) enum ConflictOutcome {
    /// A repeated conditional write lost to its own first attempt.
    Landed,
    NotCommitted,
    /// The pointer is gone, names another table, or could not be read.
    Unknown,
}

impl S3CasCommit {
    /// Loads the table a write is bound to. A table that changed since binding conflicts
    /// unless `rebase` lets the write build on the newer revision of the same table.
    pub(crate) fn open(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        rebase: bool,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(target, location, credentials, rebase, true)
    }

    /// Loads the table a metadata change is bound to. Concurrent schema or partition edits on
    /// the same table may be rebased; a dropped or replaced table is final.
    pub(crate) fn open_altered(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(target, location, credentials, true, false)
    }

    fn open_inner(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        rebase: bool,
        same_layout: bool,
    ) -> exn::Result<Self, IoError> {
        let catalog = S3CasCatalogAdapter::open(&target.warehouse, credentials.clone())?;
        let canonical = canonical_s3_warehouse(location)?;
        catalog.check_warehouse_child(&canonical)?;
        let previous = catalog.load_table(&target.namespace, &target.name)?;
        let mut stale = false;
        let matches = match (&previous, &target.base) {
            (None, None) => true,
            (Some(loaded), Some((expected_etag, expected_meta))) => {
                let table_loc = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim_end_matches('/'))
                    .unwrap_or_default();
                let current = loaded.etag == *expected_etag
                    && loaded.pointer.metadata_location == *expected_meta;
                if table_loc == canonical && !current && rebase {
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
                    if same_layout {
                        check_rebase(&bound, &latest)?;
                    } else if bound.table_uuid != latest.table_uuid
                        || bound.location.trim_end_matches('/')
                            != latest.location.trim_end_matches('/')
                    {
                        exn::bail!(IoError::cas_conflict(
                            "Iceberg catalog table was replaced during the write"
                        ));
                    }
                    stale = true;
                }
                table_loc == canonical && (current || stale)
            }
            _ => false,
        };
        if !matches {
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

    /// Looks for `snapshot_id` in the current revision after its publication conflicted.
    pub(crate) fn conflict_outcome(&self, snapshot_id: i64) -> ConflictOutcome {
        let uuid = |table: &LoadedTable| table.metadata.json()["table-uuid"].clone();
        let Ok(latest) = self.catalog.load_table(&self.namespace, &self.name) else {
            return ConflictOutcome::Unknown;
        };
        match (&self.previous, latest) {
            (_, Some(latest)) if latest.metadata.snapshots().contains_key(&snapshot_id) => {
                ConflictOutcome::Landed
            }
            (Some(previous), Some(latest)) if uuid(previous) == uuid(&latest) => {
                ConflictOutcome::NotCommitted
            }
            _ => ConflictOutcome::Unknown,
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
                    .create_table(&self.namespace, &self.name, &next)?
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
        || bound.location.trim_end_matches('/') != latest.location.trim_end_matches('/')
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
        let path = canonical_s3_warehouse(metadata)?;
        check_metadata_location(&canonical_s3_warehouse(root)?, &path)?;
        path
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

pub(super) fn check_metadata_location(root: &str, location: &str) -> exn::Result<(), IoError> {
    let inside_metadata = if crate::is_remote_uri(root) {
        location
            .strip_prefix(root)
            .and_then(|s| s.strip_prefix("/metadata/"))
            .is_some_and(|rel| !rel.is_empty())
    } else {
        Path::new(location)
            .strip_prefix(Path::new(root))
            .ok()
            .is_some_and(|rel| {
                let mut parts = rel.components();
                matches!(parts.next(), Some(std::path::Component::Normal(dir)) if dir == "metadata")
                    && parts.next().is_some()
            })
    };
    if !inside_metadata || !location.ends_with(".metadata.json") {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata file is outside the table metadata directory"
        ));
    }
    Ok(())
}
