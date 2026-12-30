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

//! Storage/catalog backend and snapshot manifest write helpers for Iceberg maintenance.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::Attempt;
use crate::iceberg::catalog::CatalogBase;
use crate::iceberg::catalog::CatalogTableTarget;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::LoadedSnapshotEntries;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::map_manifest_files_with_schemas;
use crate::iceberg::manifest::normalize_partition_value;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::resolve_file_row_ids;
use crate::iceberg::manifest::write_manifest_file_to_bytes_with_partition_schema;
use crate::iceberg::manifest::write_manifest_file_with_partition_schema;
use crate::iceberg::manifest::write_manifest_list_to_bytes;
use crate::iceberg::manifest::write_manifest_list_with_meta;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionFieldExt;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::PartitionSpecExt;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::reject_nanosecond_fields;
use crate::iceberg::metadata::reject_nested_fields;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::reader::data_file_key;
use crate::iceberg::reader::eq_delete_applies;
use crate::iceberg::reader::pos_delete_applies;
use crate::iceberg::rest_table::RestCommit;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::writer::CommitArtifacts;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::compute_partition_summaries;
use crate::iceberg::writer::current_timestamp_ms;
use crate::iceberg::writer::load_existing_metadata_version;
use crate::iceberg::writer::write_metadata_and_hint;
use crate::iceberg::writer::write_remote_metadata_and_hint_in;
use crate::object_store::ObjectStore;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;

pub(crate) enum CompactBackend {
    Local(PathBuf),
    Remote {
        io: Arc<crate::IoGlobalContext>,
        base_uri: String,
        store: Arc<OpenDalObjectStore>,
        obj_store: Arc<dyn ObjectStore>,
        catalog: Option<(CatalogTableTarget, StorageCredentials)>,
    },
}

pub(crate) struct LoadedTable {
    pub(crate) prev_ver: u64,
    pub(crate) prev_meta_uri: String,
    pub(crate) prev_meta_ts: i64,
    pub(crate) metadata: IcebergTableMetadata,
    pub(crate) catalog_base: Option<CatalogBase>,
}

pub(crate) fn validate_maintenance_version(
    metadata: &IcebergTableMetadata,
) -> exn::Result<(), IoError> {
    if metadata.format_version < 2 {
        exn::bail!(IoError::invalid_sql(
            "Iceberg maintenance requires format version 2 or 3, found v1"
        ));
    }
    Ok(())
}

impl CompactBackend {
    /// Resolve unrecorded lengths before grouping files or publishing a replacement
    /// snapshot. Untouched entries carry the resolved size into the new manifest.
    pub(crate) fn data_file_bytes(
        &self,
        table_location: &str,
        files: &mut [TrackedManifestEntry],
    ) -> exn::Result<u64, IoError> {
        let mut total = 0_u64;
        for item in files {
            let file = &mut item.entry.data_file;
            if file.file_size_in_bytes <= 0 {
                let key = self.resolve_key(table_location, &file.file_path)?;
                let len = match self.store_ref() {
                    Some(store) => crate::object_store::admitted_file_len(store, &key)?,
                    None => std::fs::metadata(&key)
                        .map_err(|err| crate::local_access_error(Path::new(&key), err))?
                        .len(),
                };
                file.file_size_in_bytes = i64::try_from(len)
                    .map_err(|_| IoError::overflow("Iceberg data file size overflow"))?;
            }
            total = total
                .checked_add(file.file_size_in_bytes as u64)
                .ok_or_else(|| IoError::overflow("Iceberg snapshot data size overflow"))?;
        }
        Ok(total)
    }

    pub(crate) fn from_location(
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_location_in(crate::object_store::ambient_io(), location, credentials)
    }

    pub(crate) fn from_location_in(
        io: Arc<crate::IoGlobalContext>,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if !is_remote_uri(location) {
            let local = local_path_from_location(location)?;
            credentials
                .location_policy()
                .check_concrete_read_path(&local.to_string_lossy())?;
            return Ok(Self::Local(local));
        }
        let base_uri = location.trim_end_matches('/').to_owned();
        let store = Arc::new(OpenDalObjectStore::from_uri_for_maintain(
            &base_uri,
            credentials.clone(),
        )?);
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        Ok(Self::Remote {
            io,
            base_uri,
            store,
            obj_store,
            catalog: None,
        })
    }

    pub(crate) fn from_catalog(
        location: &str,
        target: CatalogTableTarget,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_catalog_in(
            crate::object_store::ambient_io(),
            location,
            target,
            credentials,
        )
    }

    pub(crate) fn from_catalog_in(
        io: Arc<crate::IoGlobalContext>,
        location: &str,
        target: CatalogTableTarget,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let base_uri = location.trim_end_matches('/').to_owned();
        let store = Arc::new(OpenDalObjectStore::from_uri_for_maintain(
            &base_uri,
            credentials.clone(),
        )?);
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        Ok(Self::Remote {
            io,
            base_uri,
            store,
            obj_store,
            catalog: Some((target, credentials.clone())),
        })
    }

    pub(crate) fn store_ref(&self) -> Option<&Arc<dyn ObjectStore>> {
        match self {
            Self::Local(_) => None,
            Self::Remote { obj_store, .. } => Some(obj_store),
        }
    }

    pub(crate) fn load_metadata(&self, missing_prefix: &str) -> exn::Result<LoadedTable, IoError> {
        let (prev_ver, prev_meta_uri, metadata, catalog_base) = match self {
            Self::Local(table_dir) => {
                validate_maintenance_layout(table_dir)?;
                let Some((prev_ver, prev_meta_path, metadata)) =
                    load_existing_metadata_version(table_dir)?
                else {
                    return Err(exn::Exn::new(IoError::internal(format!(
                        "{missing_prefix} at {}",
                        table_dir.display()
                    ))));
                };
                (prev_ver, path_to_file_uri(&prev_meta_path)?, metadata, None)
            }
            Self::Remote {
                base_uri,
                catalog: Some((CatalogTableTarget::Rest(table), _)),
                ..
            } => {
                let commit = RestCommit::for_maintenance(table)?;
                let Some((ver, uri, meta)) = commit.as_ref().and_then(RestCommit::existing) else {
                    exn::bail!(IoError::table_not_found(format!(
                        "{missing_prefix} at '{}'",
                        redact_uri(base_uri)
                    )));
                };
                (
                    ver,
                    uri,
                    meta,
                    commit.map(|commit| CatalogBase::Rest(Box::new(commit))),
                )
            }
            Self::Remote {
                base_uri,
                catalog: Some((CatalogTableTarget::S3Cas(target), creds)),
                ..
            } => {
                let catalog = S3CasCatalogAdapter::open(&target.warehouse, creds.clone())?;
                let loaded = catalog
                    .load_table(&target.namespace, &target.name)?
                    .ok_or_else(|| {
                        IoError::table_not_found(format!(
                            "{missing_prefix} at '{}'",
                            redact_uri(base_uri)
                        ))
                    })?;
                let meta = crate::iceberg::s3_cas_catalog::goose_metadata(&loaded)?;
                (
                    loaded.pointer.metadata_version,
                    loaded.pointer.metadata_location.clone(),
                    meta,
                    Some(CatalogBase::S3Cas {
                        target: target.clone(),
                        credentials: creds.clone(),
                        loaded: Box::new(loaded),
                    }),
                )
            }
            Self::Remote {
                base_uri, store, ..
            } => {
                let (ver, uri, meta) = find_latest_metadata_location_in_store(store, base_uri)?
                    .ok_or_else(|| {
                        IoError::table_not_found(format!(
                            "{missing_prefix} at '{}'",
                            redact_uri(base_uri)
                        ))
                    })?;
                (ver, uri, meta, None)
            }
        };
        validate_maintenance_version(&metadata)?;
        Ok(LoadedTable {
            prev_ver,
            prev_meta_uri,
            prev_meta_ts: metadata.last_updated_ms,
            metadata,
            catalog_base,
        })
    }

    /// Loads the table a maintenance action changes and rejects the action when the table is
    /// owned by a writer other than `origin`.
    pub(crate) fn load_for_write(
        &self,
        missing_prefix: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedTable, IoError> {
        let loaded = self.load_metadata(missing_prefix)?;
        crate::iceberg::ownership::check_table_write(
            &self.table_label(),
            &loaded.metadata.properties,
            origin,
        )?;
        Ok(loaded)
    }

    fn table_label(&self) -> String {
        match self {
            Self::Local(table_dir) => table_dir.display().to_string(),
            Self::Remote {
                catalog: Some((CatalogTableTarget::Rest(table), _)),
                ..
            } => table.label(),
            Self::Remote {
                catalog: Some((CatalogTableTarget::S3Cas(target), _)),
                ..
            } => target
                .namespace
                .iter()
                .chain([&target.name])
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join("."),
            Self::Remote { base_uri, .. } => redact_uri(base_uri),
        }
    }

    /// Whether commits go through a REST catalog, which lets a conflicting commit rebase.
    pub(crate) fn is_rest(&self) -> bool {
        matches!(
            self,
            Self::Remote {
                catalog: Some((CatalogTableTarget::Rest(_), _)),
                ..
            }
        )
    }

    pub(crate) fn normalize_local_location(
        &self,
        metadata: &mut IcebergTableMetadata,
    ) -> exn::Result<(), IoError> {
        if let Self::Local(table_dir) = self
            && !metadata.location.starts_with("file://")
        {
            metadata.location = path_to_file_uri(table_dir)?;
        }
        Ok(())
    }

    pub(crate) fn resolve_key(
        &self,
        table_location: &str,
        raw: &str,
    ) -> exn::Result<String, IoError> {
        match self {
            Self::Local(table_dir) => {
                let path = resolve_iceberg_path_with_location(table_dir, Some(table_location), raw);
                path.to_str()
                    .map(|s| s.to_owned())
                    .ok_or_else(|| exn::Exn::new(IoError::invalid_sql("Non-UTF-8 Iceberg path")))
            }
            Self::Remote { store, .. } => {
                crate::iceberg::metadata::resolve_checked_iceberg_location(
                    Path::new(""),
                    Some(table_location),
                    raw,
                    store.credentials.location_policy(),
                )
            }
        }
    }

    pub(crate) fn file_key(&self, table_location: &str, raw: &str) -> FileRefKey {
        match self {
            Self::Local(table_dir) => {
                FileRefKey::Local(data_file_key(table_dir, Some(table_location), raw))
            }
            Self::Remote { .. } => FileRefKey::Remote(resolve_iceberg_location(
                Path::new(""),
                Some(table_location),
                raw,
            )),
        }
    }

    pub(crate) fn load_snapshot_entries(
        &self,
        metadata: &IcebergTableMetadata,
        snapshot: &IcebergSnapshot,
    ) -> exn::Result<LoadedSnapshotEntries, IoError> {
        let schema = metadata.current_schema()?;
        self.load_snapshot_entries_with_schema(metadata, snapshot, schema, &metadata.schemas)
    }

    /// Loads live manifest entries for `snapshot`, normalizing partition tuples to `schema`
    /// (with `historical_schemas` used only for decoding historical/dropped partition columns).
    ///
    /// Historical operations such as time-travel `CLONE AT (VERSION => ...)` must pass the
    /// snapshot's resolved schema rather than `metadata.current_schema()` so partition values are
    /// never over-promoted past the target snapshot's schema.
    pub(crate) fn load_snapshot_entries_with_schema(
        &self,
        metadata: &IcebergTableMetadata,
        snapshot: &IcebergSnapshot,
        schema: &IcebergSchema,
        historical_schemas: &[IcebergSchema],
    ) -> exn::Result<LoadedSnapshotEntries, IoError> {
        let table_location = &metadata.location;
        let store = self.store_ref();
        let ml_key = self.resolve_key(table_location, &snapshot.manifest_list)?;
        let mlist = read_manifest_list_at(store, &ml_key)?;
        let mut data = Vec::new();
        let mut deletes = Vec::new();
        let keys = mlist
            .iter()
            .map(|m| self.resolve_key(table_location, &m.manifest_path))
            .collect::<exn::Result<_, IoError>>()?;
        for (manifest_idx, (manifest, mut entries)) in mlist
            .iter()
            .zip(map_manifest_files_with_schemas(
                store,
                keys,
                historical_schemas,
                Ok,
            )?)
            .enumerate()
        {
            resolve_file_row_ids(&mut entries, manifest.content, manifest.first_row_id)?;
            // Group old and new files by the same typed tuple, including delete files.
            let spec = partition_spec(metadata, manifest.partition_spec_id)?;
            let lookup_schema = partition_lookup_schema(schema, historical_schemas, spec);
            let targets: Vec<_> = spec
                .fields
                .iter()
                .filter_map(|field| {
                    let (_, _, ty) = field.resolve_field(&lookup_schema.fields)?;
                    Some((&field.name, ty))
                })
                .collect();
            for mut entry in entries {
                if entry.status == 2 {
                    continue;
                }
                if !matches!(entry.status, 0 | 1) {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid manifest entry status {}",
                        entry.status
                    ))));
                }
                for (name, target) in &targets {
                    if let Some(Some(value)) = entry.data_file.partition.get_mut(*name)
                        && let Cow::Owned(promoted) = normalize_partition_value(value, target)?
                    {
                        *value = promoted;
                    }
                }
                let is_added = entry.status == 1;
                let effective_seq =
                    crate::iceberg::manifest::effective_entry_sequence_number(&entry, manifest);
                // Rewritten existing entries must not inherit the new manifest's sequence.
                entry.sequence_number = Some(effective_seq);
                if is_added {
                    if entry.snapshot_id.is_none() {
                        entry.snapshot_id = Some(manifest.added_snapshot_id);
                    }
                    if entry.file_sequence_number.is_none() {
                        entry.file_sequence_number = Some(manifest.sequence_number);
                    }
                }
                let wrapped = TrackedManifestEntry {
                    spec_id: manifest.partition_spec_id,
                    effective_seq,
                    legacy_mixed_manifest: manifest.content == 0,
                    source_manifest: Some(manifest_idx),
                    entry,
                };
                match wrapped.entry.data_file.content {
                    0 => data.push(wrapped),
                    1 | 2 => deletes.push(wrapped),
                    other => {
                        return Err(exn::Exn::new(IoError::invalid_sql(format!(
                            "Unsupported Iceberg data file content type {other}"
                        ))));
                    }
                }
            }
        }
        let manifest_count = mlist.len();
        Ok(LoadedSnapshotEntries {
            data,
            deletes,
            manifests: mlist,
            manifest_count,
        })
    }

    pub(crate) fn data_file_has_applicable_deletes(
        &self,
        table_location: &str,
        data: &TrackedManifestEntry,
        deletes: &[TrackedManifestEntry],
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> bool {
        let data_tf = data.as_tracked_file();
        let data_key = self.file_key(table_location, &data.entry.data_file.file_path);
        for del in deletes {
            let del_tf = del.as_tracked_file();
            match del.entry.data_file.content {
                1 => {
                    if !pos_delete_applies(&del_tf, &data_tf) {
                        continue;
                    }
                    match &del.entry.data_file.referenced_data_file {
                        Some(ref_fp) if self.file_key(table_location, ref_fp) == data_key => {
                            return true;
                        }
                        Some(_) => {}
                        None => return true,
                    }
                }
                2 if eq_delete_applies(&del_tf, &data_tf, partition_specs) => {
                    return true;
                }
                _ => {}
            }
        }
        false
    }
}

fn partition_spec(
    metadata: &IcebergTableMetadata,
    id: i32,
) -> exn::Result<&PartitionSpec, IoError> {
    metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id == id)
        .ok_or_else(|| {
            IoError::data_corruption(format!("Missing Iceberg partition spec {id}")).into()
        })
}

pub(crate) fn validate_output_spec(
    metadata: &IcebergTableMetadata,
    id: i32,
) -> exn::Result<(), IoError> {
    // Workers also load their own table metadata independently of planning.
    validate_maintenance_version(metadata)?;
    let schema = metadata.current_schema()?;
    if metadata.write_data_format()? == crate::iceberg::metadata::IcebergDataFormat::Goose {
        reject_nested_fields(&schema.fields)?;
    }
    reject_nanosecond_fields(&schema.fields)?;
    let spec = partition_spec(metadata, id)?;
    let lookup_schema = partition_lookup_schema(schema, &metadata.schemas, spec);
    spec.validate_for_write(&lookup_schema)
}

pub(crate) fn validate_output_specs(
    metadata: &IcebergTableMetadata,
    spec_ids: impl IntoIterator<Item = i32>,
) -> exn::Result<(), IoError> {
    let mut checked = HashSet::new();
    for spec_id in spec_ids {
        if checked.insert(spec_id) {
            validate_output_spec(metadata, spec_id)?;
        }
    }
    Ok(())
}

pub(crate) fn canonical_partition_key(
    part: &HashMap<String, Option<ScalarValue>>,
) -> BTreeMap<String, Option<ScalarValue>> {
    part.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

pub(crate) fn partition_specs_map(metadata: &IcebergTableMetadata) -> HashMap<i32, PartitionSpec> {
    metadata
        .partition_specs
        .iter()
        .cloned()
        .map(|s| (s.spec_id, s))
        .collect()
}

pub(crate) struct SnapshotVersionIds {
    pub(crate) next_snap: i64,
    pub(crate) next_seq: i64,
    pub(crate) next_ver: u64,
    pub(crate) eff_ver: u8,
    pub(crate) is_v3: bool,
    pub(crate) now_ms: i64,
}

impl SnapshotVersionIds {
    pub(crate) fn allocate(
        metadata: &IcebergTableMetadata,
        prev_ver: u64,
    ) -> exn::Result<Self, IoError> {
        let next_snap = allocate_snapshot_id(Some(metadata), None)?;
        let next_seq = metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
        let next_ver = prev_ver
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
        let eff_ver = metadata.format_version as u8;
        Ok(Self {
            next_snap,
            next_seq,
            next_ver,
            eff_ver,
            is_v3: eff_ver >= 3,
            now_ms: current_timestamp_ms(),
        })
    }
}

/// A freshly written snapshot manifest paired with the exact number of v3 data rows in it that
/// still inherit `first_row_id` from the manifest (both newly `ADDED` files and pre-upgrade v2
/// `EXISTING` files with `entry.first_row_id == None`).
pub(crate) struct WrittenManifest {
    pub(crate) entry: ManifestListEntry,
    pub(crate) unassigned_rows: i64,
}

/// Assigns Iceberg v3 manifest `first_row_id` values for data compaction/DML/rewrite manifests.
///
/// Every newly written v3 data manifest (`content == 0`) requires a non-null `first_row_id` and
/// reserves `unassigned_rows` IDs (covering both `ADDED` files and any v2->v3 upgraded `EXISTING`
/// files whose `entry.first_row_id` is `None`) so subsequent manifests and future appends never
/// collide in `_row_id`.
pub(crate) fn assign_compaction_manifest_row_ids(
    manifests: Vec<WrittenManifest>,
    next_row_id: &mut Option<i64>,
    is_v3: bool,
) -> exn::Result<(Vec<ManifestListEntry>, Option<i64>), IoError> {
    if !is_v3 {
        let entries = manifests
            .into_iter()
            .map(|mut m| {
                m.entry.first_row_id = None;
                m.entry
            })
            .collect();
        return Ok((entries, None));
    }
    let start = next_row_id.unwrap_or(0);
    let mut cursor = start;
    let mut out = Vec::with_capacity(manifests.len());
    for WrittenManifest {
        mut entry,
        unassigned_rows,
    } in manifests
    {
        if entry.content == 0 {
            if unassigned_rows < 0 {
                exn::bail!(IoError::data_corruption(
                    "Negative unassigned row count for row ID assignment"
                ));
            }
            entry.first_row_id = Some(cursor);
            cursor = cursor
                .checked_add(unassigned_rows)
                .ok_or_else(|| IoError::overflow("Iceberg row ID overflow"))?;
        } else {
            entry.first_row_id = None;
        }
        out.push(entry);
    }
    *next_row_id = Some(cursor);
    Ok((out, Some(cursor - start)))
}

pub(crate) enum ManifestWriteGuard<'a> {
    Local {
        table_dir: &'a Path,
        artifacts: CommitArtifacts,
    },
    Remote {
        io: Arc<crate::IoGlobalContext>,
        store: Arc<OpenDalObjectStore>,
        artifacts: RemoteCommitArtifacts,
        catalog: Option<CatalogBase>,
    },
}

impl<'a> ManifestWriteGuard<'a> {
    pub(crate) fn local(table_dir: &'a Path) -> Self {
        Self::Local {
            table_dir,
            artifacts: CommitArtifacts::default(),
        }
    }

    pub(crate) fn remote(
        store: Arc<OpenDalObjectStore>,
        artifacts: RemoteCommitArtifacts,
        catalog: Option<CatalogBase>,
    ) -> Self {
        Self::remote_in(crate::object_store::ambient_io(), store, artifacts, catalog)
    }

    pub(crate) fn remote_in(
        io: Arc<crate::IoGlobalContext>,
        store: Arc<OpenDalObjectStore>,
        artifacts: RemoteCommitArtifacts,
        catalog: Option<CatalogBase>,
    ) -> Self {
        Self::Remote {
            io,
            store,
            artifacts,
            catalog,
        }
    }

    pub(crate) fn track_remote_uri(&mut self, uri: String) {
        if let Self::Remote { artifacts, .. } = self {
            artifacts.push(uri);
        }
    }

    pub(crate) fn untrack_remote_uri(&mut self, uri: &str) {
        if let Self::Remote { artifacts, .. } = self {
            artifacts.keys.retain(|k| k != uri);
        }
    }

    pub(crate) fn track_local_path(&mut self, path: PathBuf) {
        if let Self::Local { artifacts, .. } = self {
            artifacts.paths.push(path);
        }
    }

    pub(crate) fn untrack_local_path(&mut self, path: &Path) {
        if let Self::Local { artifacts, .. } = self {
            artifacts.paths.retain(|p| p != path);
        }
    }

    pub(crate) fn write_manifest(
        &mut self,
        ctx: &SnapshotManifestWriteCtx<'_>,
        rel_path: &str,
        partition_schema: &IcebergSchema,
        partition_spec: Option<&PartitionSpec>,
        entries: &[ManifestEntry],
    ) -> exn::Result<(String, i64), IoError> {
        let manifest_uri = child_uri(ctx.base_uri, rel_path);
        let len = match self {
            Self::Local {
                table_dir,
                artifacts,
            } => {
                let manifest_abs = table_dir.join(rel_path);
                artifacts.paths.push(manifest_abs.clone());
                write_manifest_file_with_partition_schema(
                    &manifest_abs,
                    ctx.active_schema,
                    partition_schema,
                    partition_spec,
                    entries,
                    ctx.eff_ver,
                )?;
                std::fs::metadata(&manifest_abs)
                    .map_err(|e| {
                        IoError::data_corruption(format!(
                            "Failed to stat {}: {e}",
                            manifest_abs.display()
                        ))
                    })?
                    .len() as i64
            }
            Self::Remote {
                store, artifacts, ..
            } => {
                let bytes = write_manifest_file_to_bytes_with_partition_schema(
                    ctx.active_schema,
                    partition_schema,
                    partition_spec,
                    entries,
                    ctx.eff_ver,
                )?;
                let len = bytes.len() as i64;
                let st = Arc::clone(store);
                let uri = manifest_uri.clone();
                // A failed upload may still have stored the object.
                artifacts.push(manifest_uri.clone());
                crate::run_io(async move { st.write_all(&uri, bytes).await })?;
                len
            }
        };
        Ok((manifest_uri, len))
    }

    pub(crate) fn write_manifest_list(
        &mut self,
        base_uri: &str,
        rel_path: &str,
        entries: &[ManifestListEntry],
        ids: &SnapshotVersionIds,
        parent_snapshot_id: Option<i64>,
    ) -> exn::Result<String, IoError> {
        let ml_uri = child_uri(base_uri, rel_path);
        match self {
            Self::Local {
                table_dir,
                artifacts,
            } => {
                let ml_abs = table_dir.join(rel_path);
                artifacts.paths.push(ml_abs.clone());
                write_manifest_list_with_meta(
                    &ml_abs,
                    entries,
                    ids.eff_ver,
                    ids.next_snap,
                    parent_snapshot_id,
                    ids.next_seq,
                )?;
            }
            Self::Remote {
                store, artifacts, ..
            } => {
                let ml_bytes = write_manifest_list_to_bytes(
                    entries,
                    ids.eff_ver,
                    ids.next_snap,
                    parent_snapshot_id,
                    ids.next_seq,
                )?;
                let st = Arc::clone(store);
                let uri = ml_uri.clone();
                artifacts.push(ml_uri.clone());
                crate::run_io(async move { st.write_all(&uri, ml_bytes).await })?;
            }
        }
        Ok(ml_uri)
    }

    pub(crate) fn commit_metadata(
        mut self,
        metadata: &IcebergTableMetadata,
        next_ver: u64,
        prior_log: Option<(i64, String)>,
        origin: &WriteOriginWire,
    ) -> exn::Result<Attempt<()>, IoError> {
        match &mut self {
            Self::Local {
                table_dir,
                artifacts,
            } => {
                // Compacted data files, manifests and their new directories must be
                // durable before metadata that references them is published.
                artifacts.sync(table_dir)?;
                write_metadata_and_hint(
                    &table_dir.join("metadata"),
                    next_ver,
                    metadata,
                    prior_log,
                )?;
                artifacts.paths.clear();
                Ok(Attempt::Done(()))
            }
            Self::Remote {
                io,
                store,
                artifacts,
                catalog: None,
            } => {
                match write_remote_metadata_and_hint_in(
                    io,
                    store,
                    &metadata.location,
                    metadata,
                    next_ver,
                    prior_log,
                    Some(artifacts),
                ) {
                    Ok(_) => Ok(Attempt::Done(())),
                    Err(err) if err.code == goose_ir::ErrorCode::CasConflict => {
                        Ok(Attempt::Overtaken(err))
                    }
                    Err(err) => Err(err),
                }
            }
            Self::Remote {
                io,
                artifacts,
                catalog: Some(base),
                ..
            } => {
                match base.publish(metadata, prior_log, origin) {
                    Ok(()) => {
                        artifacts.keys.clear();
                        Ok(Attempt::Done(()))
                    }
                    Err(err) if err.code == goose_ir::ErrorCode::CasConflict => {
                        Ok(Attempt::Overtaken(err))
                    }
                    // Every other error means that the catalog applied nothing or was never
                    // asked, so the guard may clean up.
                    Err(err) if err.code != goose_ir::ErrorCode::CommitUnknown => Err(err),
                    Err(err) => {
                        io.retain_uncertain_uploads(artifacts.keys.iter().map(String::as_str));
                        artifacts.keys.clear();
                        Err(err)
                    }
                }
            }
        }
    }
}

pub(crate) enum ManifestFileNaming {
    DataOrDeletes,
    IndexedRewrite,
}

pub(crate) struct SnapshotManifestWriteCtx<'a> {
    pub(crate) base_uri: &'a str,
    pub(crate) active_schema: &'a IcebergSchema,
    pub(crate) all_schemas: &'a [IcebergSchema],
    pub(crate) partition_specs: &'a HashMap<i32, PartitionSpec>,
    pub(crate) next_snap: i64,
    pub(crate) next_seq: i64,
    pub(crate) commit_id: &'a str,
    pub(crate) eff_ver: u8,
    pub(crate) max_entries_per_manifest: Option<usize>,
    pub(crate) naming: ManifestFileNaming,
}

pub(crate) fn partition_lookup_schema<'a>(
    active_schema: &'a IcebergSchema,
    all_schemas: &[IcebergSchema],
    spec: &PartitionSpec,
) -> Cow<'a, IcebergSchema> {
    let missing_any = spec
        .fields
        .iter()
        .any(|pf| pf.source(&active_schema.fields).is_none());
    if !missing_any {
        return Cow::Borrowed(active_schema);
    }
    let mut ordered: Vec<&IcebergSchema> = all_schemas.iter().collect();
    ordered.sort_by_key(|a| std::cmp::Reverse(a.schema_id));
    let mut merged = active_schema.clone();
    for pf in &spec.fields {
        if pf.source(&merged.fields).is_some() {
            continue;
        }
        if let Some(hist_field) = ordered.iter().find_map(|s| pf.source(&s.fields)) {
            merged.fields.push(hist_field.clone());
        }
    }
    Cow::Owned(merged)
}

pub(crate) fn write_snapshot_manifests(
    ctx: &SnapshotManifestWriteCtx<'_>,
    data_items: &[TrackedManifestEntry],
    delete_items: &[TrackedManifestEntry],
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<Vec<WrittenManifest>, IoError> {
    let mut manifest_list_entries = Vec::new();
    let mut m_idx = 0usize;
    for (content, items) in [(0i32, data_items), (1i32, delete_items)] {
        let mut by_spec: BTreeMap<i32, Vec<&TrackedManifestEntry>> = BTreeMap::new();
        for item in items {
            by_spec.entry(item.spec_id).or_default().push(item);
        }
        for (spec_id, group) in by_spec {
            let spec = ctx.partition_specs.get(&spec_id).ok_or_else(|| {
                IoError::data_corruption(format!("Missing Iceberg partition spec {spec_id}"))
            })?;
            let part_schema = partition_lookup_schema(ctx.active_schema, ctx.all_schemas, spec);
            spec.validate_for_write(&part_schema)?;
            if content == 1 && !spec.fields.is_empty() {
                for item in &group {
                    if item.legacy_mixed_manifest
                        && item.entry.data_file.content == 1
                        && spec.fields.iter().any(|f| {
                            !item.entry.data_file.partition.contains_key(&f.name)
                                || item
                                    .entry
                                    .data_file
                                    .partition
                                    .get(&f.name)
                                    .is_some_and(Option::is_none)
                        })
                    {
                        exn::bail!(IoError::invalid_sql(
                            "Cannot rewrite legacy mixed-manifest position deletes with unset partition tuples on a partitioned table"
                        ));
                    }
                }
            }
            let chunk_size = ctx.max_entries_per_manifest.unwrap_or(group.len()).max(1);
            for chunk in group.chunks(chunk_size) {
                let entries: Vec<ManifestEntry> = chunk.iter().map(|g| g.entry.clone()).collect();
                let manifest_rel = match ctx.naming {
                    ManifestFileNaming::DataOrDeletes => {
                        let suffix = if content == 0 { "data" } else { "deletes" };
                        format!(
                            "metadata/snap-{}-{}-{suffix}-{m_idx:04}.avro",
                            ctx.next_snap, ctx.commit_id
                        )
                    }
                    ManifestFileNaming::IndexedRewrite => {
                        format!(
                            "metadata/snap-{}-{}-m{m_idx:04}.avro",
                            ctx.next_snap, ctx.commit_id
                        )
                    }
                };
                m_idx += 1;
                let ps = Some(spec);
                let (manifest_uri, manifest_len) =
                    guard.write_manifest(ctx, &manifest_rel, &part_schema, ps, &entries)?;
                let added_files = entries.iter().filter(|e| e.status == 1).count() as i32;
                let existing_files = entries.iter().filter(|e| e.status == 0).count() as i32;
                let added_rows =
                    entries
                        .iter()
                        .filter(|e| e.status == 1)
                        .try_fold(0i64, |acc, e| {
                            if e.data_file.record_count < 0 {
                                return Err(exn::Exn::new(IoError::data_corruption(
                                    "Negative Iceberg manifest entry record count",
                                )));
                            }
                            acc.checked_add(e.data_file.record_count).ok_or_else(|| {
                                exn::Exn::new(IoError::overflow("Iceberg row count overflow"))
                            })
                        })?;
                let existing_rows =
                    entries
                        .iter()
                        .filter(|e| e.status == 0)
                        .try_fold(0i64, |acc, e| {
                            if e.data_file.record_count < 0 {
                                return Err(exn::Exn::new(IoError::data_corruption(
                                    "Negative Iceberg manifest entry record count",
                                )));
                            }
                            acc.checked_add(e.data_file.record_count).ok_or_else(|| {
                                exn::Exn::new(IoError::overflow("Iceberg row count overflow"))
                            })
                        })?;
                let unassigned_rows = if content == 0 {
                    entries
                        .iter()
                        .filter(|e| e.data_file.content == 0 && e.first_row_id.is_none())
                        .try_fold(0i64, |acc, e| {
                            if e.data_file.record_count < 0 {
                                return Err(exn::Exn::new(IoError::data_corruption(
                                    "Negative Iceberg manifest entry record count",
                                )));
                            }
                            acc.checked_add(e.data_file.record_count).ok_or_else(|| {
                                exn::Exn::new(IoError::overflow("Iceberg row ID overflow"))
                            })
                        })?
                } else {
                    0
                };
                let min_seq = chunk
                    .iter()
                    .map(|g| g.effective_seq)
                    .min()
                    .unwrap_or(ctx.next_seq);
                let part_summaries = compute_partition_summaries(&part_schema, ps, &entries)?;
                manifest_list_entries.push(WrittenManifest {
                    entry: ManifestListEntry {
                        manifest_path: manifest_uri,
                        manifest_length: manifest_len,
                        partition_spec_id: spec_id,
                        content,
                        sequence_number: ctx.next_seq,
                        min_sequence_number: min_seq,
                        added_snapshot_id: ctx.next_snap,
                        added_files_count: Some(added_files),
                        existing_files_count: Some(existing_files),
                        deleted_files_count: Some(0),
                        added_rows_count: Some(added_rows),
                        existing_rows_count: Some(existing_rows),
                        deleted_rows_count: Some(0),
                        partitions: part_summaries,
                        first_row_id: None,
                    },
                    unassigned_rows,
                });
            }
        }
    }
    Ok(manifest_list_entries)
}
