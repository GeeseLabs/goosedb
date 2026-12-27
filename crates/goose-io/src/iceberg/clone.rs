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

//! Zero-copy Apache Iceberg table clone (`CREATE [OR REPLACE] TABLE dst CLONE src [AT (...)]`).
//!
//! Clones share immutable source data and delete files by canonical URI without copying any
//! Parquet, Goose, or Puffin bytes, while publishing an independent table UUID, metadata chain,
//! manifest list, and manifests under the destination table so subsequent mutations on either
//! table never affect the other.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogWrite;

use crate::IoError;
use crate::LocationPolicy;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::discover_local_metadata_checked;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::ownership::check_table_write;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::current_timestamp_ms;
use crate::iceberg::writer::new_table_uuid;
use crate::iceberg::writer::serialize_iceberg_metadata_json;
use crate::iceberg::writer::write_metadata_and_hint;
use crate::iceberg::writer::write_remote_metadata_and_hint;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;

/// Request describing a zero-copy Apache Iceberg table clone.
#[derive(Debug, Clone)]
pub struct IcebergCloneRequest {
    /// Snapshot selector on the source table (`Current`, `SnapshotId`, `TimestampMs`, `Branch`,
    /// `Tag`).
    pub selector: IcebergSnapshotSelector,
    /// When true (`CREATE OR REPLACE TABLE`), atomically replaces an existing destination table.
    pub replace: bool,
    /// Writer identity checked against any existing destination table's `goose.managed_by` fence.
    pub write_origin: WriteOriginWire,
    /// Optional catalog target for publishing the destination table.
    pub target_catalog: Option<IcebergCatalogWrite>,
}

impl Default for IcebergCloneRequest {
    fn default() -> Self {
        Self {
            selector: IcebergSnapshotSelector::Current,
            replace: false,
            write_origin: WriteOriginWire::Adhoc,
            target_catalog: None,
        }
    }
}

/// Summary of a completed zero-copy Apache Iceberg table clone.
#[derive(Debug, Clone)]
pub struct IcebergCloneReport {
    pub metadata_location: String,
    pub source_snapshot_id: Option<i64>,
    pub target_snapshot_id: Option<i64>,
    pub cloned_data_files: usize,
    pub cloned_delete_files: usize,
    pub cloned_rows: u64,
}

fn is_puffin_dv(entry: &ManifestEntry) -> bool {
    entry.data_file.content == 1
        && (entry.data_file.file_format.eq_ignore_ascii_case("PUFFIN")
            || entry.data_file.content_offset.is_some())
}

fn canonicalize_local_for_overlap(path: &Path) -> exn::Result<String, IoError> {
    let abs = crate::absolute_local_path(&path.to_string_lossy())?;
    let mut cur = abs.as_path();
    let mut tail = Vec::new();
    let base = loop {
        if cur.exists() {
            break std::fs::canonicalize(cur).map_err(|e| crate::local_access_error(cur, e))?;
        }
        let Some(name) = cur.file_name() else {
            break cur.to_path_buf();
        };
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break cur.to_path_buf();
        };
        cur = parent;
    };
    let mut resolved = base;
    for part in tail.into_iter().rev() {
        resolved.push(part);
    }
    Ok(resolved.to_string_lossy().trim_end_matches('/').to_owned())
}

fn normalize_location_for_overlap(location: &str) -> exn::Result<String, IoError> {
    if is_remote_uri(location) {
        let canonical = crate::canonicalize_remote_uri(location)?;
        Ok(canonical.trim_end_matches('/').to_owned())
    } else {
        let local = local_path_from_location(location)?;
        canonicalize_local_for_overlap(&local)
    }
}

fn locations_overlap(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

fn reject_overlapping_locations(src: &str, dst: &str) -> exn::Result<(), IoError> {
    if crate::same_storage_location(src, dst) {
        exn::bail!(IoError::invalid_sql(
            "Cannot clone an Iceberg table onto itself"
        ));
    }
    if is_remote_uri(src) == is_remote_uri(dst) {
        let src_norm = normalize_location_for_overlap(src)?;
        let dst_norm = normalize_location_for_overlap(dst)?;
        if locations_overlap(&src_norm, &dst_norm) {
            exn::bail!(IoError::invalid_sql(
                "Cannot clone an Iceberg table onto itself or an overlapping ancestor/descendant path"
            ));
        }
    }
    Ok(())
}

fn validate_clone_source_read_policy(
    src_location: &str,
    src_credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if is_remote_uri(src_location) {
        let canonical = crate::canonicalize_remote_uri(src_location)?;
        src_credentials
            .location_policy()
            .check_read_path(&canonical)?;
    } else {
        let local = local_path_from_location(src_location)?;
        src_credentials
            .location_policy()
            .check_concrete_read_path(&local.to_string_lossy())?;
    }
    Ok(())
}

fn validate_clone_dest_write_policy(
    dst_location: &str,
    dst_credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if is_remote_uri(dst_location) {
        let canonical = crate::canonicalize_remote_uri(dst_location)?;
        dst_credentials
            .location_policy()
            .check_write_path(&canonical)?;
    } else {
        let local = local_path_from_location(dst_location)?;
        if local
            .symlink_metadata()
            .is_ok_and(|meta| meta.file_type().is_symlink())
        {
            exn::bail!(IoError::access_denied(
                "Destination Iceberg clone location cannot be a symlink"
            ));
        }
        dst_credentials
            .location_policy()
            .check_write_path(&local.to_string_lossy())?;
    }
    Ok(())
}

fn load_local_metadata_checked(
    local_dir: &Path,
    policy: &LocationPolicy,
    allow_file_path: bool,
) -> exn::Result<Option<(u64, PathBuf, IcebergTableMetadata)>, IoError> {
    policy.check_concrete_read_path(&local_dir.to_string_lossy())?;
    if allow_file_path && local_dir.is_file() {
        let meta = IcebergTableMetadata::load_from_file(local_dir)?;
        return Ok(Some((0, local_dir.to_path_buf(), meta)));
    }
    let meta_dir = local_dir.join("metadata");
    if meta_dir.symlink_metadata().is_err() {
        return Ok(None);
    }
    policy.check_concrete_read_path(&meta_dir.to_string_lossy())?;
    let hint_path = meta_dir.join("version-hint.text");
    if hint_path.symlink_metadata().is_ok() {
        policy.check_concrete_read_path(&hint_path.to_string_lossy())?;
    }
    let Some((ver, meta_path)) = discover_local_metadata_checked(&meta_dir, &policy.local)? else {
        return Ok(None);
    };
    policy.check_concrete_read_path(&meta_path.to_string_lossy())?;
    let meta = IcebergTableMetadata::load_from_file(&meta_path)?;
    Ok(Some((ver, meta_path, meta)))
}

fn validate_local_snapshot_manifest_paths(
    src_dir: &Path,
    src_meta: &IcebergTableMetadata,
    snap: &IcebergSnapshot,
    policy: &LocationPolicy,
) -> exn::Result<(), IoError> {
    let ml_resolved = resolve_checked_iceberg_location(
        src_dir,
        Some(&src_meta.location),
        &snap.manifest_list,
        policy,
    )?;
    let mlist = read_manifest_list_at(None, &ml_resolved)?;
    for entry in &mlist {
        let _ = resolve_checked_iceberg_location(
            src_dir,
            Some(&src_meta.location),
            &entry.manifest_path,
            policy,
        )?;
    }
    Ok(())
}

fn canonicalize_cloned_uri(
    src_local_dir: Option<&Path>,
    src_table_location: &str,
    dst_remote: bool,
    raw: &str,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<String, IoError> {
    let resolved = if let Some(src_dir) = src_local_dir {
        if dst_remote {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg clone cannot reference local source files"
            ));
        }
        let abs = resolve_iceberg_path_with_location(src_dir, Some(src_table_location), raw);
        let abs_str = abs.to_string_lossy();
        src_credentials
            .location_policy()
            .check_concrete_read_path(&abs_str)?;
        dst_credentials
            .location_policy()
            .check_concrete_read_path(&abs_str)?;
        path_to_file_uri(&abs)?
    } else {
        let uri = resolve_checked_iceberg_location(
            Path::new(""),
            Some(src_table_location),
            raw,
            src_credentials.location_policy(),
        )?;
        if dst_remote && !is_remote_uri(&uri) {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg clone cannot reference local source files"
            ));
        }
        dst_credentials
            .location_policy()
            .check_concrete_read_path(&uri)?;
        uri
    };
    Ok(resolved)
}

fn canonicalize_cloned_entries(
    items: Vec<TrackedManifestEntry>,
    src_local_dir: Option<&Path>,
    src_table_location: &str,
    dst_remote: bool,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<Vec<TrackedManifestEntry>, IoError> {
    let mut out = Vec::with_capacity(items.len());
    for mut item in items {
        item.entry.data_file.file_path = canonicalize_cloned_uri(
            src_local_dir,
            src_table_location,
            dst_remote,
            &item.entry.data_file.file_path,
            src_credentials,
            dst_credentials,
        )?;
        if let Some(ref_fp) = item.entry.data_file.referenced_data_file.take() {
            item.entry.data_file.referenced_data_file = Some(canonicalize_cloned_uri(
                src_local_dir,
                src_table_location,
                dst_remote,
                &ref_fp,
                src_credentials,
                dst_credentials,
            )?);
        }
        out.push(item);
    }
    Ok(out)
}

fn build_cloned_properties(
    src_props: &HashMap<String, String>,
    existing_dst: Option<&IcebergTableMetadata>,
    write_origin: &WriteOriginWire,
) -> HashMap<String, String> {
    let mut props = src_props.clone();
    props.remove(MANAGED_BY_PROPERTY);
    match write_origin {
        WriteOriginWire::Managed(owner) => {
            props.insert(MANAGED_BY_PROPERTY.to_owned(), owner.clone());
        }
        WriteOriginWire::Override => {
            if let Some(owner) = existing_dst.and_then(|m| m.properties.get(MANAGED_BY_PROPERTY)) {
                props.insert(MANAGED_BY_PROPERTY.to_owned(), owner.clone());
            }
        }
        WriteOriginWire::Adhoc => {}
    }
    props
}

fn schema_fields_equal(a: &IcebergSchema, b: &IcebergSchema) -> bool {
    serde_json::to_value(&a.fields).ok() == serde_json::to_value(&b.fields).ok()
}

fn spec_fields_equal(a: &PartitionSpec, b: &PartitionSpec) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields.iter().zip(&b.fields).all(|(x, y)| {
            x.source_id == y.source_id
                && x.name == y.name
                && x.transform.eq_ignore_ascii_case(&y.transform)
        })
}

fn spec_compatible_with_schema(spec: &PartitionSpec, schema: &IcebergSchema) -> bool {
    spec.fields
        .iter()
        .all(|pf| pf.source(&schema.fields).is_some())
}

fn select_active_default_spec_id(
    src_meta: &IcebergTableMetadata,
    active_schema: &IcebergSchema,
    data_items: &[TrackedManifestEntry],
) -> i32 {
    if src_meta
        .partition_specs
        .iter()
        .find(|s| s.spec_id == src_meta.default_spec_id)
        .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
    {
        return src_meta.default_spec_id;
    }
    for item in data_items {
        if src_meta
            .partition_specs
            .iter()
            .find(|s| s.spec_id == item.spec_id)
            .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
        {
            return item.spec_id;
        }
    }
    src_meta
        .partition_specs
        .iter()
        .find(|s| spec_compatible_with_schema(s, active_schema))
        .map_or(src_meta.default_spec_id, |s| s.spec_id)
}

fn required_spec_ids(
    active_default_spec_id: i32,
    data_items: &[TrackedManifestEntry],
    delete_items: &[TrackedManifestEntry],
) -> HashSet<i32> {
    let mut ids = HashSet::new();
    ids.insert(active_default_spec_id);
    for item in data_items.iter().chain(delete_items.iter()) {
        ids.insert(item.spec_id);
    }
    ids
}

fn sort_orders_compatible(
    extra: &HashMap<String, serde_json::Value>,
    schema: &IcebergSchema,
) -> bool {
    let field_ids: HashSet<i32> = schema.fields.iter().map(|f| f.id).collect();
    let Some(orders) = extra
        .get("sort-orders")
        .and_then(serde_json::Value::as_array)
    else {
        return false;
    };
    orders.iter().all(|order| {
        order
            .get("fields")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|fields| {
                fields.iter().all(|f| {
                    f.get("source-id")
                        .and_then(serde_json::Value::as_i64)
                        .and_then(|id| i32::try_from(id).ok())
                        .is_some_and(|id| field_ids.contains(&id))
                })
            })
    })
}

struct ClonedMetadataLayout {
    metadata: IcebergTableMetadata,
    spec_id_remap: HashMap<i32, i32>,
}

struct ClonedMetadataBuildInput<'a> {
    src_meta: &'a IcebergTableMetadata,
    active_schema: &'a IcebergSchema,
    active_default_spec_id: i32,
    used_spec_ids: &'a HashSet<i32>,
    existing_dst: Option<&'a IcebergTableMetadata>,
    dst_uri: String,
    now_ms: i64,
    write_origin: &'a WriteOriginWire,
}

fn validate_metadata_spec(
    meta: &IcebergTableMetadata,
    existing_dst: Option<&IcebergTableMetadata>,
) -> exn::Result<(), IoError> {
    let bytes = serialize_iceberg_metadata_json(meta, None)?;
    let parsed = goose_iceberg_spec::TableMetadata::parse(&bytes).map_err(|e| {
        IoError::invalid_sql(format!(
            "Cloned table metadata violates Apache Iceberg schema or partition evolution rules: {e}"
        ))
    })?;
    let parsed_prior = match existing_dst {
        Some(prev) => {
            let prev_bytes = serialize_iceberg_metadata_json(prev, None)?;
            Some(
                goose_iceberg_spec::TableMetadata::parse(&prev_bytes).map_err(|e| {
                    IoError::data_corruption(format!(
                        "Existing destination table metadata is invalid: {e}"
                    ))
                })?,
            )
        }
        None => None,
    };
    parsed
        .validate_schema_transition(parsed_prior.as_ref())
        .map_err(|e| {
            IoError::invalid_sql(format!(
                "Cloned table metadata violates Apache Iceberg schema transition rules: {e}"
            ))
        })?;
    Ok(())
}

fn build_cloned_metadata_skeleton(
    input: ClonedMetadataBuildInput<'_>,
) -> exn::Result<ClonedMetadataLayout, IoError> {
    let ClonedMetadataBuildInput {
        src_meta,
        active_schema,
        active_default_spec_id,
        used_spec_ids,
        existing_dst,
        dst_uri,
        now_ms,
        write_origin,
    } = input;
    let mut spec_id_remap = HashMap::new();
    let Some(prev) = existing_dst else {
        // Keep only schemas at or before `active_schema.schema_id` so historical snapshot
        // clones never carry future evolved schemas that break `validate_schema_transition`.
        let mut schemas: Vec<IcebergSchema> = src_meta
            .schemas
            .iter()
            .filter(|s| s.schema_id <= active_schema.schema_id)
            .cloned()
            .collect();
        if !schemas
            .iter()
            .any(|s| s.schema_id == active_schema.schema_id)
        {
            schemas.push(active_schema.clone());
        }
        let partition_specs: Vec<PartitionSpec> = src_meta
            .partition_specs
            .iter()
            .filter(|s| used_spec_ids.contains(&s.spec_id))
            .cloned()
            .collect();
        for spec in &partition_specs {
            spec_id_remap.insert(spec.spec_id, spec.spec_id);
        }
        let mut max_part_id = 999i32;
        for spec in &partition_specs {
            for pf in &spec.fields {
                max_part_id = max_part_id.max(pf.field_id);
            }
        }
        let mut extra = HashMap::new();
        extra.insert(
            "last-partition-id".to_owned(),
            serde_json::json!(max_part_id),
        );
        if sort_orders_compatible(&src_meta.extra, active_schema) {
            for key in ["sort-orders", "default-sort-order-id"] {
                if let Some(val) = src_meta.extra.get(key) {
                    extra.insert(key.to_owned(), val.clone());
                }
            }
        }
        extra.insert("refs".to_owned(), serde_json::json!({}));
        extra.insert("snapshot-log".to_owned(), serde_json::json!([]));
        let last_column_id = schemas
            .iter()
            .flat_map(|s| s.fields.iter().map(|f| f.id))
            .fold(0, i32::max)
            .max(src_meta.last_column_id);
        let metadata = IcebergTableMetadata {
            format_version: src_meta.format_version,
            table_uuid: new_table_uuid(),
            location: dst_uri,
            last_sequence_number: 0,
            last_updated_ms: now_ms,
            last_column_id,
            current_schema_id: active_schema.schema_id,
            schemas,
            default_spec_id: active_default_spec_id,
            partition_specs,
            properties: build_cloned_properties(&src_meta.properties, None, write_origin),
            current_snapshot_id: None,
            snapshots: Vec::new(),
            next_row_id: if src_meta.format_version >= 3 {
                Some(src_meta.next_row_id.unwrap_or(0))
            } else {
                None
            },
            extra,
        };
        validate_metadata_spec(&metadata, None)?;
        return Ok(ClonedMetadataLayout {
            metadata,
            spec_id_remap,
        });
    };

    let format_version = src_meta.format_version.max(prev.format_version);
    let last_sequence_number = prev.last_sequence_number.max(src_meta.last_sequence_number);
    let last_column_id = prev.last_column_id.max(src_meta.last_column_id);
    let next_row_id = if format_version >= 3 {
        Some(
            prev.next_row_id
                .unwrap_or(0)
                .max(src_meta.next_row_id.unwrap_or(0)),
        )
    } else {
        None
    };

    let mut schemas = prev.schemas.clone();
    let current_schema_id = if prev
        .current_schema()
        .is_ok_and(|cur| schema_fields_equal(cur, active_schema))
    {
        prev.current_schema_id
    } else {
        let next_sid = schemas
            .iter()
            .map(|s| s.schema_id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg schema-id overflow"))?;
        let mut cloned_schema = active_schema.clone();
        cloned_schema.schema_id = next_sid;
        schemas.push(cloned_schema);
        next_sid
    };

    let mut partition_specs = prev.partition_specs.clone();
    let mut max_spec_id = partition_specs.iter().map(|s| s.spec_id).max().unwrap_or(0);
    let mut max_part_field_id = prev.last_partition_id()?;
    for src_spec in src_meta
        .partition_specs
        .iter()
        .filter(|s| used_spec_ids.contains(&s.spec_id))
    {
        if let Some(existing) = partition_specs
            .iter()
            .find(|s| spec_fields_equal(s, src_spec))
        {
            spec_id_remap.insert(src_spec.spec_id, existing.spec_id);
        } else {
            max_spec_id = max_spec_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg spec-id overflow"))?;
            let mut new_spec = src_spec.clone();
            new_spec.spec_id = max_spec_id;
            for pf in &mut new_spec.fields {
                max_part_field_id = max_part_field_id
                    .checked_add(1)
                    .ok_or_else(|| IoError::overflow("Iceberg partition field-id overflow"))?;
                pf.field_id = max_part_field_id;
            }
            partition_specs.push(new_spec);
            spec_id_remap.insert(src_spec.spec_id, max_spec_id);
        }
    }
    let default_spec_id = spec_id_remap
        .get(&active_default_spec_id)
        .copied()
        .unwrap_or(prev.default_spec_id);

    let mut extra = prev.extra.clone();
    extra.insert(
        "last-partition-id".to_owned(),
        serde_json::json!(max_part_field_id),
    );
    if !extra.contains_key("sort-orders") && sort_orders_compatible(&src_meta.extra, active_schema)
    {
        for key in ["sort-orders", "default-sort-order-id"] {
            if let Some(val) = src_meta.extra.get(key) {
                extra.insert(key.to_owned(), val.clone());
            }
        }
    }
    let table_uuid = if prev.table_uuid.is_empty() {
        new_table_uuid()
    } else {
        prev.table_uuid.clone()
    };

    let metadata = IcebergTableMetadata {
        format_version,
        table_uuid,
        location: dst_uri,
        last_sequence_number,
        last_updated_ms: now_ms,
        last_column_id,
        current_schema_id,
        schemas,
        default_spec_id,
        partition_specs,
        properties: build_cloned_properties(&src_meta.properties, Some(prev), write_origin),
        current_snapshot_id: prev.current_snapshot_id,
        snapshots: prev.snapshots.clone(),
        next_row_id,
        extra,
    };
    validate_metadata_spec(&metadata, Some(prev))?;
    Ok(ClonedMetadataLayout {
        metadata,
        spec_id_remap,
    })
}

/// Live and historical file paths observed on an existing destination table before `replace: true`
/// so shared live files preserve their original `EXISTING` allocation and dropped historical
/// data files are never silently reintroduced with conflicting v3 row IDs.
#[derive(Default)]
struct PrevDestinationFiles {
    live_by_path: HashMap<(String, Option<i64>), TrackedManifestEntry>,
    dropped_data_paths: HashSet<String>,
}

fn load_prev_destination_files(
    prev: &IcebergTableMetadata,
    dst_backend: &CompactBackend,
    dst_local_dir: Option<&Path>,
    dst_credentials: &StorageCredentials,
) -> exn::Result<PrevDestinationFiles, IoError> {
    let mut state = PrevDestinationFiles::default();
    let Some(cur_id) = prev.current_snapshot_id else {
        return Ok(state);
    };
    let normalize_entry_path = |raw: &str| -> exn::Result<String, IoError> {
        if is_remote_uri(raw) {
            let canon = crate::canonicalize_remote_uri(raw)?;
            dst_credentials.location_policy().check_read_path(&canon)?;
            return Ok(canon);
        }
        if let Some(dir) = dst_local_dir {
            let abs = resolve_iceberg_path_with_location(dir, Some(&prev.location), raw);
            path_to_file_uri(&abs)
        } else {
            resolve_checked_iceberg_location(
                Path::new(""),
                Some(&prev.location),
                raw,
                dst_credentials.location_policy(),
            )
        }
    };
    if let Some(cur_snap) = prev.snapshots.iter().find(|s| s.snapshot_id == cur_id) {
        if let Some(dir) = dst_local_dir {
            validate_local_snapshot_manifest_paths(
                dir,
                prev,
                cur_snap,
                dst_credentials.location_policy(),
            )?;
        }
        let entries = dst_backend.load_snapshot_entries(prev, cur_snap)?;
        for item in entries.data.into_iter().chain(entries.deletes) {
            let norm = normalize_entry_path(&item.entry.data_file.file_path)?;
            let offset = item.entry.data_file.content_offset;
            state.live_by_path.insert((norm, offset), item);
        }
    }
    for snap in &prev.snapshots {
        if snap.snapshot_id == cur_id {
            continue;
        }
        if let Some(dir) = dst_local_dir {
            validate_local_snapshot_manifest_paths(
                dir,
                prev,
                snap,
                dst_credentials.location_policy(),
            )?;
        }
        let entries = dst_backend.load_snapshot_entries(prev, snap)?;
        for item in entries.data {
            let norm = normalize_entry_path(&item.entry.data_file.file_path)?;
            let offset = item.entry.data_file.content_offset;
            if !state.live_by_path.contains_key(&(norm.clone(), offset)) {
                state.dropped_data_paths.insert(norm);
            }
        }
    }
    Ok(state)
}

struct CloneSnapshotInput<'a> {
    src_meta: &'a IcebergTableMetadata,
    src_snap: Option<&'a IcebergSnapshot>,
    data_items: &'a [TrackedManifestEntry],
    delete_items: &'a [TrackedManifestEntry],
    spec_id_remap: &'a HashMap<i32, i32>,
    existing_dst: Option<&'a IcebergTableMetadata>,
    prev_files: &'a PrevDestinationFiles,
    next_ver: u64,
    now_ms: i64,
}

fn prepare_cloned_snapshot_entries(
    items: &[TrackedManifestEntry],
    spec_id_remap: &HashMap<i32, i32>,
    prev_files: &PrevDestinationFiles,
    dst_snap_id: i64,
    dst_seq: i64,
    is_v3: bool,
) -> exn::Result<Vec<TrackedManifestEntry>, IoError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if is_v3 && item.entry.data_file.content == 1 && !is_puffin_dv(&item.entry) {
            exn::bail!(IoError::invalid_sql(
                "Cannot zero-copy clone Iceberg v3 table with legacy Parquet position delete files; run OPTIMIZE first"
            ));
        }
        let path = &item.entry.data_file.file_path;
        if item.entry.data_file.content == 0 && prev_files.dropped_data_paths.contains(path) {
            exn::bail!(IoError::invalid_sql(
                "Cannot replace table via CLONE when reintroducing a previously dropped data file; DROP TABLE and re-clone instead"
            ));
        }
        let mut cloned = item.clone();
        if let Some(prev_live) = prev_files
            .live_by_path
            .get(&(path.clone(), item.entry.data_file.content_offset))
        {
            // File is already live in the replaced table's current snapshot: retain its exact
            // EXISTING metadata and v3 row allocation to preserve AllocationHistory invariants.
            cloned.spec_id = prev_live.spec_id;
            cloned.effective_seq = prev_live.effective_seq;
            cloned.entry.status = 0;
            cloned.entry.snapshot_id = prev_live.entry.snapshot_id;
            cloned.entry.sequence_number = prev_live
                .entry
                .sequence_number
                .or(Some(prev_live.effective_seq));
            cloned.entry.file_sequence_number = prev_live
                .entry
                .file_sequence_number
                .or(Some(prev_live.effective_seq));
            cloned.entry.first_row_id = prev_live.entry.first_row_id;
        } else {
            cloned.spec_id = spec_id_remap
                .get(&item.spec_id)
                .copied()
                .unwrap_or(item.spec_id);
            cloned.entry.status = 1;
            cloned.entry.snapshot_id = Some(dst_snap_id);
            cloned.entry.sequence_number = Some(item.effective_seq);
            cloned.entry.file_sequence_number = Some(dst_seq);
            if is_v3 && cloned.entry.data_file.content == 0 {
                cloned.entry.first_row_id = None;
            }
        }
        out.push(cloned);
    }
    Ok(out)
}

fn attach_cloned_snapshot(
    dst_meta: &mut IcebergTableMetadata,
    input: &CloneSnapshotInput<'_>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<(i64, u64), IoError> {
    let CloneSnapshotInput {
        src_meta,
        src_snap,
        data_items,
        delete_items,
        spec_id_remap,
        existing_dst,
        prev_files,
        next_ver,
        now_ms,
    } = *input;
    let dst_snap_id = allocate_snapshot_id(existing_dst, None)?;
    let parent_snapshot_id = existing_dst.and_then(|m| m.current_snapshot_id);
    let base_seq = dst_meta
        .last_sequence_number
        .max(src_meta.last_sequence_number)
        .max(src_snap.map_or(0, |s| s.sequence_number));
    let dst_seq = base_seq
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
    let eff_ver = dst_meta.format_version as u8;
    let is_v3 = eff_ver >= 3;
    let commit_id = new_run_id();
    let active_schema = dst_meta.current_schema()?.clone();
    let specs_map = partition_specs_map(dst_meta);

    let staged_data = prepare_cloned_snapshot_entries(
        data_items,
        spec_id_remap,
        prev_files,
        dst_snap_id,
        dst_seq,
        is_v3,
    )?;
    let staged_deletes = prepare_cloned_snapshot_entries(
        delete_items,
        spec_id_remap,
        prev_files,
        dst_snap_id,
        dst_seq,
        is_v3,
    )?;

    let ctx = SnapshotManifestWriteCtx {
        base_uri: &dst_meta.location,
        active_schema: &active_schema,
        all_schemas: &dst_meta.schemas,
        partition_specs: &specs_map,
        next_snap: dst_snap_id,
        next_seq: dst_seq,
        commit_id: &commit_id,
        eff_ver,
        max_entries_per_manifest: None,
        naming: ManifestFileNaming::DataOrDeletes,
    };
    let written = write_snapshot_manifests(&ctx, &staged_data, &staged_deletes, guard)?;
    let first_row_id_before = dst_meta.next_row_id;
    let (manifest_entries, assigned_rows) =
        assign_compaction_manifest_row_ids(written, &mut dst_meta.next_row_id, is_v3)?;

    let ids = SnapshotVersionIds {
        next_snap: dst_snap_id,
        next_seq: dst_seq,
        next_ver,
        eff_ver,
        is_v3,
        now_ms,
    };
    let ml_rel = format!("metadata/snap-{dst_snap_id}-1-{commit_id}.avro");
    let ml_uri = guard.write_manifest_list(
        &dst_meta.location,
        &ml_rel,
        &manifest_entries,
        &ids,
        parent_snapshot_id,
    )?;

    let total_records = staged_data.iter().try_fold(0u64, |acc, item| {
        let count = u64::try_from(item.entry.data_file.record_count).map_err(|_| {
            IoError::data_corruption("Negative Iceberg manifest entry record count")
        })?;
        acc.checked_add(count)
            .ok_or_else(|| IoError::overflow("Iceberg cloned row count overflow"))
    })?;
    let total_data_bytes = staged_data.iter().try_fold(0u64, |acc, item| {
        let sz = u64::try_from(item.entry.data_file.file_size_in_bytes)
            .map_err(|_| IoError::data_corruption("Negative Iceberg manifest entry file size"))?;
        acc.checked_add(sz)
            .ok_or_else(|| IoError::overflow("Iceberg cloned file size overflow"))
    })?;
    let added_data_files = staged_data.iter().filter(|i| i.entry.status == 1).count();
    let added_records = staged_data
        .iter()
        .filter(|i| i.entry.status == 1)
        .try_fold(0u64, |acc, item| {
            let count = u64::try_from(item.entry.data_file.record_count).map_err(|_| {
                IoError::data_corruption("Negative Iceberg manifest entry record count")
            })?;
            acc.checked_add(count)
                .ok_or_else(|| IoError::overflow("Iceberg cloned row count overflow"))
        })?;
    let mut total_pos_deletes = 0u64;
    let mut total_eq_deletes = 0u64;
    for item in &staged_deletes {
        let count = u64::try_from(item.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg delete entry record count"))?;
        match item.entry.data_file.content {
            1 => {
                total_pos_deletes = total_pos_deletes
                    .checked_add(count)
                    .ok_or_else(|| IoError::overflow("Iceberg cloned position delete overflow"))?;
            }
            2 => {
                total_eq_deletes = total_eq_deletes
                    .checked_add(count)
                    .ok_or_else(|| IoError::overflow("Iceberg cloned equality delete overflow"))?;
            }
            _ => {}
        }
    }

    let mut summary = HashMap::new();
    let op = if parent_snapshot_id.is_some() {
        "overwrite"
    } else {
        "append"
    };
    summary.insert("operation".to_owned(), op.to_owned());
    summary.insert("added-data-files".to_owned(), added_data_files.to_string());
    summary.insert("added-records".to_owned(), added_records.to_string());
    summary.insert("total-data-files".to_owned(), staged_data.len().to_string());
    summary.insert(
        "total-delete-files".to_owned(),
        staged_deletes.len().to_string(),
    );
    summary.insert("total-records".to_owned(), total_records.to_string());
    summary.insert("total-files-size".to_owned(), total_data_bytes.to_string());
    if total_pos_deletes > 0 {
        summary.insert(
            "total-position-deletes".to_owned(),
            total_pos_deletes.to_string(),
        );
    }
    if total_eq_deletes > 0 {
        summary.insert(
            "total-equality-deletes".to_owned(),
            total_eq_deletes.to_string(),
        );
    }
    crate::iceberg::health::compute_physical_health_tracked(
        dst_meta,
        &staged_data,
        &staged_deletes,
    )
    .write_to_summary(&mut summary);

    dst_meta.last_sequence_number = dst_seq;
    dst_meta.current_snapshot_id = Some(dst_snap_id);
    dst_meta.snapshots.push(IcebergSnapshot {
        snapshot_id: dst_snap_id,
        parent_snapshot_id,
        sequence_number: dst_seq,
        timestamp_ms: now_ms,
        manifest_list: ml_uri,
        schema_id: Some(dst_meta.current_schema_id),
        summary,
        first_row_id: is_v3.then_some(first_row_id_before.unwrap_or(0)),
        added_rows: is_v3.then_some(assigned_rows.unwrap_or(0)),
    });
    let mut refs = dst_meta
        .extra
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .cloned()
        .unwrap_or_default();
    refs.insert(
        "main".to_owned(),
        serde_json::json!({
            "snapshot-id": dst_snap_id,
            "type": "branch",
        }),
    );
    dst_meta
        .extra
        .insert("refs".to_owned(), serde_json::Value::Object(refs));
    let mut snap_log = dst_meta
        .extra
        .get("snapshot-log")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    snap_log.push(serde_json::json!({
        "timestamp-ms": now_ms,
        "snapshot-id": dst_snap_id,
    }));
    dst_meta.extra.insert(
        "snapshot-log".to_owned(),
        serde_json::Value::Array(snap_log),
    );
    Ok((dst_snap_id, total_records))
}

struct DestinationVersion {
    next_ver: u64,
    prior_log: Option<(i64, String)>,
    existing_meta: Option<IcebergTableMetadata>,
}

fn check_existing_destination(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    replace: bool,
    write_origin: &WriteOriginWire,
    label: &str,
) -> exn::Result<DestinationVersion, IoError> {
    let Some((prev_ver, prev_uri, prev_meta)) = existing else {
        return Ok(DestinationVersion {
            next_ver: 1,
            prior_log: None,
            existing_meta: None,
        });
    };
    if !replace {
        exn::bail!(IoError::invalid_sql(format!(
            "Destination Iceberg table '{label}' already exists; use CREATE OR REPLACE TABLE ... CLONE"
        )));
    }
    check_table_write(label, &prev_meta.properties, write_origin)?;
    let next_ver = prev_ver
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
    Ok(DestinationVersion {
        next_ver,
        prior_log: Some((prev_meta.last_updated_ms, prev_uri)),
        existing_meta: Some(prev_meta),
    })
}

fn publish_via_catalog_guarded(
    catalog: &CatalogCommit,
    bytes: Vec<u8>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<String, IoError> {
    match catalog.publish(bytes) {
        Ok(published) => {
            match guard {
                ManifestWriteGuard::Local { artifacts, .. } => artifacts.paths.clear(),
                ManifestWriteGuard::Remote { artifacts, .. } => artifacts.keys.clear(),
            }
            Ok(published)
        }
        Err(err) if err.code == goose_ir::ErrorCode::CommitUnknown => {
            match guard {
                ManifestWriteGuard::Local { artifacts, .. } => artifacts.paths.clear(),
                ManifestWriteGuard::Remote { artifacts, .. } => {
                    crate::IoGlobalContext::current()
                        .retain_uncertain_uploads(artifacts.keys.iter().map(String::as_str));
                    artifacts.keys.clear();
                }
            }
            Err(err)
        }
        Err(err) => Err(err),
    }
}

/// Publish the pin before exposing destination metadata. Replacement preserves destination
/// history, so the previous pin must also survive a failed or ambiguous destination commit.
fn pin_clone_source(
    backend: &CompactBackend,
    source: &IcebergTableMetadata,
    snapshot: &IcebergSnapshot,
    destination_uuid: &str,
    origin: &WriteOriginWire,
) -> exn::Result<(), IoError> {
    let name = format!("goose-clone-{destination_uuid}");
    let id = snapshot.snapshot_id;
    let tag = serde_json::json!({"type": "tag", "snapshot-id": id, "max-ref-age-ms": i64::MAX});
    retry_overtaken(|| {
        let mut head = backend.load_for_write("No source Iceberg table found", origin)?;
        let meta = &mut head.metadata;
        if meta.table_uuid != source.table_uuid
            || !crate::same_storage_location(&meta.location, &source.location)
            || !meta
                .snapshots
                .iter()
                .any(|s| s.snapshot_id == id && s.manifest_list == snapshot.manifest_list)
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg clone source changed or snapshot expired"
            ));
        }
        let refs = meta
            .extra
            .entry("refs".into())
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or_else(|| IoError::data_corruption("Invalid Iceberg snapshot refs"))?;
        if let Some(old) = refs.get(&name) {
            if old == &tag {
                return Ok(Attempt::Done(()));
            }
            let old_id = old["snapshot-id"]
                .as_i64()
                .filter(|_| old["type"] == "tag")
                .ok_or_else(|| IoError::cas_conflict("Iceberg clone pin name already in use"))?;
            if old_id != id {
                let history = format!("{name}-{old_id}");
                if refs.contains_key(&history) {
                    exn::bail!(IoError::cas_conflict(
                        "Iceberg clone history tag already in use"
                    ));
                }
                refs.insert(history, old.clone());
            }
        }
        let history = format!("{name}-{id}");
        if refs.get(&history) == Some(&tag) {
            refs.remove(&history);
        }
        refs.insert(name.clone(), tag.clone());
        meta.last_updated_ms = current_timestamp_ms().max(head.prev_meta_ts);
        let next = head
            .prev_ver
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
        let guard = match backend {
            CompactBackend::Local(dir) => ManifestWriteGuard::local(dir),
            CompactBackend::Remote { store, .. } => ManifestWriteGuard::remote(
                store.clone(),
                RemoteCommitArtifacts::new(store.clone()),
                head.catalog_base,
            ),
        };
        guard.commit_metadata(
            meta,
            next,
            Some((head.prev_meta_ts, head.prev_meta_uri)),
            origin,
        )
    })
}

/// Performs a zero-copy Apache Iceberg table clone from `src_location` (at `request.selector`)
/// to `dst_location`. Sharing files requires permission to write the source retention tag.
/// A read-only source fails before destination publication.
pub fn clone_iceberg_table(
    src_location: &str,
    src_catalog: Option<CatalogTableTarget>,
    src_credentials: &StorageCredentials,
    dst_location: &str,
    dst_credentials: &StorageCredentials,
    request: IcebergCloneRequest,
) -> exn::Result<IcebergCloneReport, IoError> {
    let src_remote = is_remote_uri(src_location);
    let dst_remote = is_remote_uri(dst_location);
    if dst_remote && !src_remote {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg clone cannot reference local source files"
        ));
    }
    reject_overlapping_locations(src_location, dst_location)?;

    validate_clone_source_read_policy(src_location, src_credentials)?;
    validate_clone_dest_write_policy(dst_location, dst_credentials)?;
    crate::validate_dataset_ancestors(dst_location, dst_credentials)?;

    let (src_backend, src_meta, src_local_dir): (
        CompactBackend,
        IcebergTableMetadata,
        Option<PathBuf>,
    ) = match src_catalog {
        Some(target) => {
            let backend = CompactBackend::from_catalog(src_location, target, src_credentials)?;
            let loaded = backend.load_metadata("No source Iceberg table found")?;
            let local_dir = if !is_remote_uri(&loaded.metadata.location) {
                let dir = local_path_from_location(&loaded.metadata.location)?;
                src_credentials
                    .location_policy()
                    .check_concrete_read_path(&dir.to_string_lossy())?;
                Some(dir)
            } else {
                None
            };
            (backend, loaded.metadata, local_dir)
        }
        None if src_remote => {
            let canonical = crate::canonicalize_remote_uri(src_location)?;
            let backend = CompactBackend::from_location(&canonical, src_credentials)?;
            let loaded = backend.load_metadata("No source Iceberg table found")?;
            // A registered source may select an older metadata file. CAS against the table root.
            let backend =
                if canonical.ends_with(".json") && is_remote_uri(&loaded.metadata.location) {
                    CompactBackend::from_location(&loaded.metadata.location, src_credentials)?
                } else {
                    backend
                };
            (backend, loaded.metadata, None)
        }
        None => {
            let local_src = local_path_from_location(src_location)?;
            let Some((_, _, meta)) =
                load_local_metadata_checked(&local_src, src_credentials.location_policy(), true)?
            else {
                exn::bail!(IoError::table_not_found("No source Iceberg table found"));
            };
            if is_remote_uri(&meta.location) {
                exn::bail!(IoError::access_denied(
                    "Local source Iceberg metadata cannot reference a remote table location"
                ));
            }
            let meta_local_dir = local_path_from_location(&meta.location)?;
            src_credentials
                .location_policy()
                .check_concrete_read_path(&meta_local_dir.to_string_lossy())?;
            let backend_dir = if local_src.is_file() {
                meta_local_dir
            } else {
                local_src
            };
            (
                CompactBackend::Local(backend_dir.clone()),
                meta,
                Some(backend_dir),
            )
        }
    };

    let src_meta_is_remote = is_remote_uri(&src_meta.location);
    if src_remote && !src_meta_is_remote {
        exn::bail!(IoError::access_denied(
            "Remote source Iceberg metadata cannot reference a local table location"
        ));
    }
    if dst_remote && !src_meta_is_remote {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg clone cannot reference local source files"
        ));
    }
    reject_overlapping_locations(&src_meta.location, dst_location)?;

    if !(2..=3).contains(&src_meta.format_version) {
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg CLONE requires format version 2 or 3, found v{}",
            src_meta.format_version
        )));
    }
    let is_current = matches!(request.selector, IcebergSnapshotSelector::Current);
    let src_snap = src_meta.resolve_selector(request.selector)?.cloned();
    let active_schema_id = if is_current {
        src_meta.current_schema_id
    } else {
        src_snap
            .as_ref()
            .and_then(|s| s.schema_id)
            .unwrap_or(src_meta.current_schema_id)
    };
    let active_schema = src_meta
        .schemas
        .iter()
        .find(|s| s.schema_id == active_schema_id)
        .ok_or_else(|| {
            IoError::data_corruption(format!(
                "Source Iceberg snapshot references unknown schema {active_schema_id}"
            ))
        })?
        .clone();

    let (data_items, delete_items) = if let Some(ref snap) = src_snap {
        if let Some(ref local_dir) = src_local_dir {
            validate_local_snapshot_manifest_paths(
                local_dir,
                &src_meta,
                snap,
                src_credentials.location_policy(),
            )?;
        }
        let mut clone_schemas: Vec<IcebergSchema> = src_meta
            .schemas
            .iter()
            .filter(|s| s.schema_id <= active_schema.schema_id)
            .cloned()
            .collect();
        if !clone_schemas
            .iter()
            .any(|s| s.schema_id == active_schema.schema_id)
        {
            clone_schemas.push(active_schema.clone());
        }
        let entries = src_backend.load_snapshot_entries_with_schema(
            &src_meta,
            snap,
            &active_schema,
            &clone_schemas,
        )?;
        let data = canonicalize_cloned_entries(
            entries.data,
            src_local_dir.as_deref(),
            &src_meta.location,
            dst_remote,
            src_credentials,
            dst_credentials,
        )?;
        let deletes = canonicalize_cloned_entries(
            entries.deletes,
            src_local_dir.as_deref(),
            &src_meta.location,
            dst_remote,
            src_credentials,
            dst_credentials,
        )?;
        (data, deletes)
    } else {
        (Vec::new(), Vec::new())
    };

    let active_default_spec_id =
        select_active_default_spec_id(&src_meta, &active_schema, &data_items);
    let used_spec_ids = required_spec_ids(active_default_spec_id, &data_items, &delete_items);
    let cloned_data_files = data_items.len();
    let cloned_delete_files = delete_items.len();
    let now_ms = current_timestamp_ms();
    let dst_label = redact_uri(dst_location);

    let shared = src_snap
        .as_ref()
        .filter(|_| cloned_data_files != 0 || cloned_delete_files != 0);
    let mut lock_paths = Vec::new();
    if shared.is_some() {
        let policy = src_credentials.location_policy();
        policy.check_write_path(&src_meta.location)?;
        if let CompactBackend::Local(dir) = &src_backend {
            policy.check_write_path(&dir.to_string_lossy())?;
            policy.check_write_path(&dir.join("metadata").to_string_lossy())?;
            lock_paths.push(crate::LocalPathPolicy::resolve_path(dir)?);
        }
    }
    if !dst_remote {
        lock_paths.push(crate::LocalPathPolicy::resolve_path(
            &local_path_from_location(dst_location)?,
        )?);
    }
    // Opposite-direction local clones must acquire the two table locks in the same order.
    lock_paths.sort();
    let _locks = lock_paths
        .iter()
        .map(|path| lock_sink_target(path))
        .collect::<exn::Result<Vec<_>, IoError>>()?;
    let pin_source = |dst: &IcebergTableMetadata| {
        if let Some(snapshot) = shared {
            pin_clone_source(
                &src_backend,
                &src_meta,
                snapshot,
                &dst.table_uuid,
                &request.write_origin,
            )?;
        }
        Ok::<_, exn::Exn<IoError>>(())
    };

    if let Some(target) = &request.target_catalog {
        let catalog = CatalogCommit::open(target, dst_location, dst_credentials)?
            .with_write_origin(&request.write_origin);
        let DestinationVersion {
            next_ver,
            prior_log,
            existing_meta,
        } = check_existing_destination(
            catalog.existing()?,
            request.replace,
            &request.write_origin,
            &dst_label,
        )?;
        let dst_uri = if dst_remote {
            crate::canonicalize_remote_uri(dst_location)?
                .trim_end_matches('/')
                .to_owned()
        } else {
            path_to_file_uri(&local_path_from_location(dst_location)?)?
        };
        let ClonedMetadataLayout {
            metadata: mut dst_meta,
            spec_id_remap,
        } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
            src_meta: &src_meta,
            active_schema: &active_schema,
            active_default_spec_id,
            used_spec_ids: &used_spec_ids,
            existing_dst: existing_meta.as_ref(),
            dst_uri,
            now_ms,
            write_origin: &request.write_origin,
        })?;
        if let CatalogCommit::Rest(rest) = &catalog
            && let Some(uuid) = rest.staged_uuid()
        {
            dst_meta.table_uuid = uuid.to_owned();
        }
        let (target_snapshot_id, cloned_rows, meta_loc) = if dst_remote {
            let store = Arc::new(OpenDalObjectStore::from_uri(
                &dst_meta.location,
                dst_credentials.clone(),
            )?);
            let prev_files = if let Some(ref prev) = existing_meta {
                let dst_backend =
                    CompactBackend::from_location(&dst_meta.location, dst_credentials)?;
                load_prev_destination_files(prev, &dst_backend, None, dst_credentials)?
            } else {
                PrevDestinationFiles::default()
            };
            let mut guard =
                ManifestWriteGuard::remote(store.clone(), RemoteCommitArtifacts::new(store), None);
            let (snap_id, rows) = if src_snap.is_some()
                || existing_meta
                    .as_ref()
                    .and_then(|m| m.current_snapshot_id)
                    .is_some()
            {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: src_snap.as_ref(),
                    data_items: &data_items,
                    delete_items: &delete_items,
                    spec_id_remap: &spec_id_remap,
                    existing_dst: existing_meta.as_ref(),
                    prev_files: &prev_files,
                    next_ver,
                    now_ms,
                };
                let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
                (Some(sid), r)
            } else {
                (None, 0)
            };
            let bytes = serialize_iceberg_metadata_json(&dst_meta, prior_log)?;
            pin_source(&dst_meta)?;
            let published = publish_via_catalog_guarded(&catalog, bytes, &mut guard)?;
            (snap_id, rows, published)
        } else {
            let dst_dir = local_path_from_location(dst_location)?;
            ensure_directories(&dst_dir, Path::new("data"))?;
            ensure_directories(&dst_dir, Path::new("metadata"))?;
            if next_ver > 1 {
                validate_maintenance_layout(&dst_dir)?;
            }
            let prev_files = if let Some(ref prev) = existing_meta {
                let dst_backend = CompactBackend::Local(dst_dir.clone());
                load_prev_destination_files(prev, &dst_backend, Some(&dst_dir), dst_credentials)?
            } else {
                PrevDestinationFiles::default()
            };
            let mut guard = ManifestWriteGuard::local(&dst_dir);
            let (snap_id, rows) = if src_snap.is_some()
                || existing_meta
                    .as_ref()
                    .and_then(|m| m.current_snapshot_id)
                    .is_some()
            {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: src_snap.as_ref(),
                    data_items: &data_items,
                    delete_items: &delete_items,
                    spec_id_remap: &spec_id_remap,
                    existing_dst: existing_meta.as_ref(),
                    prev_files: &prev_files,
                    next_ver,
                    now_ms,
                };
                let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
                (Some(sid), r)
            } else {
                (None, 0)
            };
            if let ManifestWriteGuard::Local {
                ref artifacts,
                table_dir,
            } = guard
            {
                artifacts.sync(table_dir)?;
            }
            let bytes = serialize_iceberg_metadata_json(&dst_meta, prior_log)?;
            pin_source(&dst_meta)?;
            let published = publish_via_catalog_guarded(&catalog, bytes, &mut guard)?;
            (snap_id, rows, published)
        };
        return Ok(IcebergCloneReport {
            metadata_location: meta_loc,
            source_snapshot_id: src_snap.map(|s| s.snapshot_id),
            target_snapshot_id,
            cloned_data_files,
            cloned_delete_files,
            cloned_rows,
        });
    }

    if !dst_remote {
        let dst_dir = local_path_from_location(dst_location)?;
        let existing = if dst_dir.exists() {
            load_local_metadata_checked(&dst_dir, dst_credentials.location_policy(), false)?
                .map(|(ver, path, meta)| {
                    Ok::<_, exn::Exn<IoError>>((ver, path_to_file_uri(&path)?, meta))
                })
                .transpose()?
        } else {
            None
        };
        let DestinationVersion {
            next_ver,
            prior_log,
            existing_meta,
        } = check_existing_destination(
            existing,
            request.replace,
            &request.write_origin,
            &dst_label,
        )?;
        ensure_directories(&dst_dir, Path::new("data"))?;
        ensure_directories(&dst_dir, Path::new("metadata"))?;
        if next_ver > 1 {
            validate_maintenance_layout(&dst_dir)?;
        }
        let dst_uri = path_to_file_uri(&dst_dir)?;
        let ClonedMetadataLayout {
            metadata: mut dst_meta,
            spec_id_remap,
        } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
            src_meta: &src_meta,
            active_schema: &active_schema,
            active_default_spec_id,
            used_spec_ids: &used_spec_ids,
            existing_dst: existing_meta.as_ref(),
            dst_uri,
            now_ms,
            write_origin: &request.write_origin,
        })?;
        let prev_files = if let Some(ref prev) = existing_meta {
            let dst_backend = CompactBackend::Local(dst_dir.clone());
            load_prev_destination_files(prev, &dst_backend, Some(&dst_dir), dst_credentials)?
        } else {
            PrevDestinationFiles::default()
        };
        let mut guard = ManifestWriteGuard::local(&dst_dir);
        let (target_snapshot_id, cloned_rows) = if src_snap.is_some()
            || existing_meta
                .as_ref()
                .and_then(|m| m.current_snapshot_id)
                .is_some()
        {
            let input = CloneSnapshotInput {
                src_meta: &src_meta,
                src_snap: src_snap.as_ref(),
                data_items: &data_items,
                delete_items: &delete_items,
                spec_id_remap: &spec_id_remap,
                existing_dst: existing_meta.as_ref(),
                prev_files: &prev_files,
                next_ver,
                now_ms,
            };
            let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
            (Some(sid), r)
        } else {
            (None, 0)
        };
        if let ManifestWriteGuard::Local {
            ref artifacts,
            table_dir,
        } = guard
        {
            artifacts.sync(table_dir)?;
        }
        pin_source(&dst_meta)?;
        write_metadata_and_hint(&dst_dir.join("metadata"), next_ver, &dst_meta, prior_log)?;
        if let ManifestWriteGuard::Local {
            ref mut artifacts, ..
        } = guard
        {
            artifacts.paths.clear();
        }
        let meta_path = dst_dir
            .join("metadata")
            .join(format!("v{next_ver}.metadata.json"));
        return Ok(IcebergCloneReport {
            metadata_location: meta_path.to_string_lossy().into_owned(),
            source_snapshot_id: src_snap.map(|s| s.snapshot_id),
            target_snapshot_id,
            cloned_data_files,
            cloned_delete_files,
            cloned_rows,
        });
    }

    let canonical_dst = crate::canonicalize_remote_uri(dst_location)?;
    let store = Arc::new(OpenDalObjectStore::from_uri(
        &canonical_dst,
        dst_credentials.clone(),
    )?);
    let existing = find_latest_metadata_location_in_store(&store, &canonical_dst)?;
    let DestinationVersion {
        next_ver,
        prior_log,
        existing_meta,
    } = check_existing_destination(existing, request.replace, &request.write_origin, &dst_label)?;
    let ClonedMetadataLayout {
        metadata: mut dst_meta,
        spec_id_remap,
    } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
        src_meta: &src_meta,
        active_schema: &active_schema,
        active_default_spec_id,
        used_spec_ids: &used_spec_ids,
        existing_dst: existing_meta.as_ref(),
        dst_uri: canonical_dst.trim_end_matches('/').to_owned(),
        now_ms,
        write_origin: &request.write_origin,
    })?;
    let prev_files = if let Some(ref prev) = existing_meta {
        let dst_backend = CompactBackend::from_location(&dst_meta.location, dst_credentials)?;
        load_prev_destination_files(prev, &dst_backend, None, dst_credentials)?
    } else {
        PrevDestinationFiles::default()
    };
    let mut guard = ManifestWriteGuard::remote(
        store.clone(),
        RemoteCommitArtifacts::new(store.clone()),
        None,
    );
    let (target_snapshot_id, cloned_rows) = if src_snap.is_some()
        || existing_meta
            .as_ref()
            .and_then(|m| m.current_snapshot_id)
            .is_some()
    {
        let input = CloneSnapshotInput {
            src_meta: &src_meta,
            src_snap: src_snap.as_ref(),
            data_items: &data_items,
            delete_items: &delete_items,
            spec_id_remap: &spec_id_remap,
            existing_dst: existing_meta.as_ref(),
            prev_files: &prev_files,
            next_ver,
            now_ms,
        };
        let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
        (Some(sid), r)
    } else {
        (None, 0)
    };
    let ManifestWriteGuard::Remote {
        ref mut artifacts, ..
    } = guard
    else {
        unreachable!("remote clone uses remote manifest guard");
    };
    pin_source(&dst_meta)?;
    let published = write_remote_metadata_and_hint(
        &store,
        &dst_meta.location,
        &dst_meta,
        next_ver,
        prior_log,
        Some(artifacts),
    )?;
    Ok(IcebergCloneReport {
        metadata_location: published,
        source_snapshot_id: src_snap.map(|s| s.snapshot_id),
        target_snapshot_id,
        cloned_data_files,
        cloned_delete_files,
        cloned_rows,
    })
}
