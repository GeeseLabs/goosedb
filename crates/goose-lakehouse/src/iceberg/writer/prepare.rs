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

//! The next table state of a commit, derived from the current metadata and the write mode.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
use goose_ir::CommitPrecondition;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogRebasePolicy;
use crate::iceberg::dml::occ_rebase::is_pure_replace;
use crate::iceberg::health::compute_physical_health;
use crate::iceberg::health::has_default_identity_sort_order;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::map_manifest_files;
use crate::iceberg::manifest::map_manifest_files_with_schemas;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::PartitionSpecExt;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::temporal_columns;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergCommitResult;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::schema::build_partition_spec;
use crate::iceberg::writer::schema::evolve_overwrite_partition_spec;
use crate::iceberg::writer::schema::evolve_overwrite_schema;
use crate::iceberg::writer::schema::ir_schema_to_iceberg;
use crate::iceberg::writer::schema::validate_inherited_schema;
use crate::iceberg::writer::schema::validate_type_versions;
use crate::object_store::ObjectStore;

/// Maximum number of recent snapshots scanned when matching `goose.idempotency_key`.
pub(crate) const MAX_IDEMPOTENCY_HISTORY_SCAN: usize = 1024;

/// Running totals that a snapshot summary reports for the whole table.
#[derive(Clone, Copy)]
pub(crate) struct SnapshotTotals {
    pub(crate) files: i64,
    pub(crate) records: i64,
    pub(crate) bytes: Option<i64>,
    pub(crate) delete_files: Option<i64>,
    pub(crate) pos_deletes: Option<i64>,
    pub(crate) eq_deletes: Option<i64>,
    pub(crate) small_data_files: u64,
    pub(crate) puffin_dv_files: u64,
    pub(crate) unclustered_bytes: u64,
}

impl SnapshotTotals {
    pub(crate) const EMPTY: Self = Self {
        files: 0,
        records: 0,
        bytes: Some(0),
        delete_files: Some(0),
        pos_deletes: Some(0),
        eq_deletes: Some(0),
        small_data_files: 0,
        puffin_dv_files: 0,
        unclustered_bytes: 0,
    };
}

/// The metadata and identifiers a commit builds its snapshot on. An append carries the
/// current manifests and totals; an overwrite starts from an evolved schema and spec.
pub(crate) struct PreparedCommitState {
    pub(crate) metadata: IcebergTableMetadata,
    pub(crate) mode: IcebergCommitMode,
    pub(crate) now_ms: i64,
    pub(crate) effective_format_version: u8,
    pub(crate) next_version: u64,
    pub(crate) next_snapshot_id: i64,
    pub(crate) next_seq: i64,
    pub(crate) parent_snapshot_id: Option<i64>,
    pub(crate) active_schema: IcebergSchema,
    pub(crate) active_part_spec: Option<PartitionSpec>,
    pub(crate) existing_entries: Vec<ManifestEntry>,
    pub(crate) prior_manifests: Vec<ManifestListEntry>,
    pub(crate) prior_meta_log_entry: Option<(i64, String)>,
    pub(crate) prior_totals: SnapshotTotals,
}

/// Target storage location for [`prepare_commit_state`].
pub(crate) struct CommitStorageTarget<'a> {
    pub(crate) store: Option<&'a Arc<dyn ObjectStore>>,
    pub(crate) table_dir: &'a Path,
    pub(crate) table_uri: &'a str,
    pub(crate) force_file_uri_location: bool,
}

/// Write schema, partitioning, mode, options, and timestamp for [`prepare_commit_state`].
pub(crate) struct CommitWriteSpec<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) partition_by: &'a [String],
    pub(crate) mode: IcebergCommitMode,
    pub(crate) options: &'a SinkOptions,
    pub(crate) now_ms: i64,
}

impl PreparedCommitState {
    pub(crate) fn next_row_id_after(&self, rows: i64) -> exn::Result<Option<i64>, IoError> {
        if self.effective_format_version < 3 {
            return Ok(None);
        }
        let first = self.metadata.next_row_id.unwrap_or(0);
        let next = first
            .checked_add(rows)
            .ok_or_else(|| IoError::overflow("Iceberg row ID overflow"))?;
        Ok(Some(next))
    }
}

pub fn new_empty_metadata(
    format_version: u8,
    location: String,
    now_ms: i64,
    ice_schema: IcebergSchema,
    part_spec: Option<PartitionSpec>,
    last_column_id: i32,
) -> IcebergTableMetadata {
    IcebergTableMetadata {
        format_version: i32::from(format_version),
        table_uuid: new_table_uuid(),
        location,
        last_sequence_number: 0,
        last_updated_ms: now_ms,
        last_column_id,
        current_schema_id: ice_schema.schema_id,
        schemas: vec![ice_schema],
        default_spec_id: part_spec.as_ref().map_or(0, |s| s.spec_id),
        partition_specs: part_spec.into_iter().collect(),
        properties: HashMap::new(),
        current_snapshot_id: None,
        snapshots: Vec::new(),
        next_row_id: (format_version >= 3).then_some(0),
        extra: HashMap::new(),
    }
}

/// Records the caller's properties on a table this write creates. Explicit write options
/// applied afterwards take precedence over properties with the same key.
///
/// A managed writer owns the tables it creates: the new table records the writer as its
/// `goose.managed_by` owner, and naming a different owner is rejected. Ad-hoc writers cannot
/// squat `goose.managed_by` on table creation; only a matching `Managed` writer or `Override`
/// may create a managed table.
pub(crate) fn apply_new_table_properties(
    metadata: &mut IcebergTableMetadata,
    location: &str,
    options: &SinkOptions,
) -> exn::Result<(), IoError> {
    for (key, value) in &options.table_properties {
        let value = value
            .as_ref()
            .ok_or_else(|| IoError::invalid_sql("Cannot remove properties from a new table"))?;
        metadata.properties.insert(key.clone(), value.clone());
    }
    if let WriteOriginWire::Managed(owner) = &options.write_origin {
        let stored = metadata
            .properties
            .entry(MANAGED_BY_PROPERTY.to_owned())
            .or_insert_with(|| owner.clone());
        if stored != owner {
            exn::bail!(IoError::access_denied(format!(
                "Table owner '{stored}' does not match write origin '{owner}'"
            )));
        }
    }
    check_write_origin(Some(metadata), location, options)
}

pub(crate) fn replace_properties(
    metadata: &mut IcebergTableMetadata,
    location: &str,
    options: &SinkOptions,
) -> exn::Result<(), IoError> {
    metadata.set_write_options(options);
    for (key, value) in &options.table_properties {
        if let Some(value) = value {
            metadata.properties.insert(key.clone(), value.clone());
        } else {
            metadata.properties.remove(key);
        }
    }
    check_write_origin(Some(metadata), location, options)
}

/// Rejects a write that would replace `existing` metadata of a table owned by another
/// writer. A new table has no owner yet.
pub(crate) fn check_write_origin(
    existing: Option<&IcebergTableMetadata>,
    location: &str,
    options: &SinkOptions,
) -> exn::Result<(), IoError> {
    match existing {
        Some(meta) => crate::iceberg::ownership::check_table_write(
            &crate::iceberg::ownership::table_label(location, options),
            &meta.properties,
            &options.write_origin,
        ),
        None => Ok(()),
    }
}

pub(crate) fn new_table_uuid() -> String {
    let mut bytes = [0u8; 16];
    aws_lc_rs::rand::fill(&mut bytes).expect("OS cryptographic RNG unavailable");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let high = u64::from_be_bytes(bytes[..8].try_into().expect("8 bytes"));
    let low = u64::from_be_bytes(bytes[8..].try_into().expect("8 bytes"));
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0xffff,
        low >> 48,
        low & 0xffff_ffff_ffff
    )
}

/// Assign missing table identity only to the metadata being published. A v1 read
/// must not invent a different UUID each time the table is opened.
pub(crate) fn upgrade_table_format(metadata: &mut IcebergTableMetadata, requested: u8) -> u8 {
    let version = requested.max(metadata.format_version as u8);
    metadata.format_version = i32::from(version);
    if metadata.table_uuid.is_empty() {
        metadata.table_uuid = new_table_uuid();
    }
    if version >= 3 {
        metadata.next_row_id.get_or_insert(0);
    }
    version
}

// Merge at most one bin per append. Fifteen prior manifests plus the new
// manifest fit an 8 MiB target when each input is at most 512 KiB.
fn merge_candidates(
    store: Option<&Arc<dyn ObjectStore>>,
    table_dir: &Path,
    metadata: &IcebergTableMetadata,
    manifests: &mut Vec<ManifestListEntry>,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    const FAN_IN: usize = 15;
    let eligible = |m: &ManifestListEntry| {
        m.content == 0
            && m.partition_spec_id == metadata.default_spec_id
            && m.deleted_files_count == Some(0)
            && m.added_files_count.is_some_and(|n| n >= 0)
            && m.existing_files_count.is_some_and(|n| n >= 0)
            && (1..=512 * 1024).contains(&m.manifest_length)
            && (metadata.format_version < 3 || m.first_row_id.is_some())
    };
    if manifests
        .iter()
        .filter(|m| eligible(m))
        .take(FAN_IN)
        .count()
        < FAN_IN
    {
        return Ok(Vec::new());
    }

    let mut existing = Vec::new();
    for m in manifests.extract_if(.., |m| eligible(m)).take(FAN_IN) {
        let key = resolve_iceberg_location(table_dir, Some(&metadata.location), &m.manifest_path);
        if store.is_some()
            && crate::is_remote_uri(&metadata.location)
            && !crate::is_remote_uri(&key)
        {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg table cannot reference local manifest path"
            ));
        }
        let entries = read_snapshot_manifest_at_with_schemas(
            store,
            &key,
            &m,
            Some(m.manifest_length as usize),
            &metadata.schemas,
        )?;
        let key = crate::redact_uri(&key);
        if entries.len() as i64
            != i64::from(m.added_files_count.unwrap_or(-1))
                + i64::from(m.existing_files_count.unwrap_or(-1))
        {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid manifest counts in {key}"
            )));
        }
        for mut entry in entries {
            if entry.data_file.content != 0 || entry.status == 2 {
                exn::bail!(IoError::data_corruption(format!(
                    "Unexpected delete in {key}"
                )));
            }
            // Materialize inheritance before moving a file to the new snapshot.
            if entry.status == 1 {
                entry.snapshot_id.get_or_insert(m.added_snapshot_id);
                entry.sequence_number.get_or_insert(m.sequence_number);
                entry.file_sequence_number.get_or_insert(m.sequence_number);
                entry.status = 0;
            } else if entry.status == 0 {
                // Existing v1/legacy entries without an explicit sequence number must never
                // inherit the rewritten manifest's sequence number.
                entry.sequence_number.get_or_insert(0);
                entry.file_sequence_number.get_or_insert(0);
            }
            existing.push(entry);
        }
    }
    Ok(existing)
}

fn read_prior_append_state(
    store: Option<&Arc<dyn ObjectStore>>,
    table_dir: &Path,
    prev_meta: &IcebergTableMetadata,
) -> exn::Result<(Vec<ManifestListEntry>, SnapshotTotals), IoError> {
    let Some(cur_snap) = prev_meta.resolve_snapshot(None)? else {
        return Ok((Vec::new(), SnapshotTotals::EMPTY));
    };
    let ml_key = resolve_iceberg_location(
        table_dir,
        Some(&prev_meta.location),
        &cur_snap.manifest_list,
    );
    if store.is_some()
        && crate::is_remote_uri(&prev_meta.location)
        && !crate::is_remote_uri(&ml_key)
    {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg table cannot reference local manifest list"
        ));
    }
    let mut mlist = read_manifest_list_at(store, &ml_key)?;
    // A v1 manifest list may omit file and row counts (omitted file counts decode as -1).
    // Reconstruct every missing counter before carrying that manifest into a v2/v3 list.
    let missing: Vec<_> = mlist
        .iter_mut()
        .filter(|manifest| {
            manifest.added_files_count.is_none_or(|n| n < 0)
                || manifest.existing_files_count.is_none_or(|n| n < 0)
                || manifest.deleted_files_count.is_none_or(|n| n < 0)
                || manifest.added_rows_count.is_none_or(|n| n < 0)
                || manifest.existing_rows_count.is_none_or(|n| n < 0)
                || manifest.deleted_rows_count.is_none_or(|n| n < 0)
        })
        .collect();
    let keys: Vec<String> = missing
        .iter()
        .map(|m| {
            let key =
                resolve_iceberg_location(table_dir, Some(&prev_meta.location), &m.manifest_path);
            if store.is_some()
                && crate::is_remote_uri(&prev_meta.location)
                && !crate::is_remote_uri(&key)
            {
                exn::bail!(IoError::access_denied(
                    "Remote Iceberg table cannot reference local manifest path"
                ));
            }
            Ok(key)
        })
        .collect::<exn::Result<Vec<_>, IoError>>()?;
    let counts = map_manifest_files(store, keys, |entries| {
        let mut added_files = 0_i32;
        let mut existing_files = 0_i32;
        let mut deleted_files = 0_i32;
        let mut added_rows = 0_i64;
        let mut existing_rows = 0_i64;
        let mut deleted_rows = 0_i64;
        for entry in entries {
            let rows = entry.data_file.record_count;
            if rows < 0 {
                return Err(IoError::data_corruption("Negative data file record count").into());
            }
            let (file_counter, row_counter) = match entry.status {
                0 => (&mut existing_files, &mut existing_rows),
                1 => (&mut added_files, &mut added_rows),
                2 => (&mut deleted_files, &mut deleted_rows),
                status => {
                    return Err(IoError::data_corruption(format!(
                        "Invalid manifest entry status {status}"
                    ))
                    .into());
                }
            };
            *file_counter = file_counter
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg manifest file count overflow"))?;
            *row_counter = row_counter
                .checked_add(rows)
                .ok_or_else(|| IoError::overflow("Iceberg manifest row count overflow"))?;
        }
        Ok([
            (existing_files, existing_rows),
            (added_files, added_rows),
            (deleted_files, deleted_rows),
        ])
    })?;
    for (manifest, totals) in missing.into_iter().zip(counts) {
        let [
            (existing_files, existing_rows),
            (added_files, added_rows),
            (deleted_files, deleted_rows),
        ] = totals;
        if manifest.added_files_count.is_none_or(|n| n < 0) {
            manifest.added_files_count = Some(added_files);
        }
        if manifest.existing_files_count.is_none_or(|n| n < 0) {
            manifest.existing_files_count = Some(existing_files);
        }
        if manifest.deleted_files_count.is_none_or(|n| n < 0)
            || manifest.deleted_rows_count.is_none_or(|n| n < 0)
        {
            manifest.deleted_rows_count = Some(deleted_rows);
        }
        if manifest.deleted_files_count.is_none_or(|n| n < 0) {
            manifest.deleted_files_count = Some(deleted_files);
        }
        if manifest.added_rows_count.is_none() {
            manifest.added_rows_count = Some(added_rows);
        }
        if manifest.existing_rows_count.is_none() {
            manifest.existing_rows_count = Some(existing_rows);
        }
    }
    let parse_non_neg = |k: &str| {
        cur_snap
            .summary
            .get(k)
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|&n| n >= 0)
    };
    let records = if let Some(total) = parse_non_neg("total-records") {
        total
    } else {
        mlist
            .iter()
            .filter(|m| m.content == 0)
            .try_fold(0_i64, |n, m| {
                n.checked_add(m.added_rows_count?)?
                    .checked_add(m.existing_rows_count?)
            })
            .ok_or_else(|| IoError::overflow("Iceberg snapshot row count overflow"))?
    };
    let sum_live_files = |content: i32| -> exn::Result<i64, IoError> {
        mlist
            .iter()
            .filter(|m| m.content == content)
            .try_fold(0_i64, |n, m| {
                n.checked_add(i64::from(m.added_files_count.unwrap_or(-1)))?
                    .checked_add(i64::from(m.existing_files_count.unwrap_or(-1)))
            })
            .ok_or_else(|| IoError::overflow("Iceberg snapshot file count overflow").into())
    };
    let files = match parse_non_neg("total-data-files") {
        Some(total) => total,
        None => sum_live_files(0)?,
    };
    let delete_files = parse_non_neg("total-delete-files");
    let parse_u64 = |k: &str| {
        cur_snap
            .summary
            .get(k)
            .and_then(|v| v.trim().parse::<u64>().ok())
    };
    let has_sort = has_default_identity_sort_order(prev_meta);
    let mut small_data_files = parse_u64(SUMMARY_SMALL_DATA_FILES);
    let mut puffin_dv_files = parse_u64(SUMMARY_PUFFIN_DV_FILES);
    let mut unclustered_bytes = if has_sort {
        parse_u64(SUMMARY_UNCLUSTERED_BYTES)
    } else {
        Some(0)
    };
    if small_data_files.is_none() || puffin_dv_files.is_none() || unclustered_bytes.is_none() {
        if files == 0 && delete_files == Some(0) {
            small_data_files.get_or_insert(0);
            puffin_dv_files.get_or_insert(0);
            unclustered_bytes.get_or_insert(0);
        } else {
            let need_data = small_data_files.is_none() || unclustered_bytes.is_none();
            let need_deletes = puffin_dv_files.is_none();
            let live_manifests: Vec<&ManifestListEntry> = mlist
                .iter()
                .filter(|m| {
                    let has_live = m.added_files_count.is_some_and(|n| n > 0)
                        || m.existing_files_count.is_some_and(|n| n > 0);
                    has_live && ((m.content == 0 && need_data) || (m.content == 1 && need_deletes))
                })
                .collect();
            let live_keys: Vec<String> = live_manifests
                .iter()
                .map(|m| {
                    let key = resolve_iceberg_location(
                        table_dir,
                        Some(&prev_meta.location),
                        &m.manifest_path,
                    );
                    if store.is_some()
                        && crate::is_remote_uri(&prev_meta.location)
                        && !crate::is_remote_uri(&key)
                    {
                        exn::bail!(IoError::access_denied(
                            "Remote Iceberg table cannot reference local manifest path"
                        ));
                    }
                    Ok(key)
                })
                .collect::<exn::Result<Vec<_>, IoError>>()?;
            let decoded =
                map_manifest_files_with_schemas(store, live_keys, &prev_meta.schemas, Ok)?;
            let mut live_data: Vec<(i32, ManifestEntry)> = Vec::new();
            let mut live_deletes: Vec<ManifestEntry> = Vec::new();
            for (manifest, entries) in live_manifests.into_iter().zip(decoded) {
                for entry in entries.into_iter().filter(|e| e.status != 2) {
                    if entry.data_file.content == 0 {
                        live_data.push((manifest.partition_spec_id, entry));
                    } else {
                        live_deletes.push(entry);
                    }
                }
            }
            let data_refs: Vec<(i32, &ManifestEntry)> =
                live_data.iter().map(|(s, e)| (*s, e)).collect();
            let del_refs: Vec<&ManifestEntry> = live_deletes.iter().collect();
            let backfilled = compute_physical_health(prev_meta, &data_refs, &del_refs);
            small_data_files.get_or_insert(backfilled.small_data_files);
            puffin_dv_files.get_or_insert(backfilled.puffin_dv_files);
            unclustered_bytes.get_or_insert(backfilled.unclustered_bytes);
        }
    }
    let totals = SnapshotTotals {
        files,
        records,
        bytes: parse_non_neg("total-files-size"),
        // A data append carries forward any embedded deletes in inherited manifests.
        delete_files,
        pos_deletes: parse_non_neg("total-position-deletes"),
        eq_deletes: parse_non_neg("total-equality-deletes"),
        small_data_files: small_data_files.unwrap_or(0),
        puffin_dv_files: puffin_dv_files.unwrap_or(0),
        unclustered_bytes: unclustered_bytes.unwrap_or(0),
    };
    Ok((mlist, totals))
}

/// Run the overwrite preparation against the same revision a commit would use.
/// Overwrites have no prior manifests to read and preparation publishes nothing.
pub(crate) fn preflight_existing_overwrite(
    location: &str,
    credentials: &StorageCredentials,
    schema: &Schema,
    partition_by: &[String],
    options: &SinkOptions,
    expected_rows: u64,
) -> exn::Result<bool, IoError> {
    let remote = crate::is_remote_uri(location);
    let existing = if let Some(target) = options.iceberg_catalog.as_deref() {
        crate::iceberg::catalog::CatalogCommit::open_with_policy(
            target,
            location,
            credentials,
            CatalogRebasePolicy {
                same_layout: false,
                expected_snapshot: options.expected_version,
                idempotency_key: options.idempotency_key(),
            },
        )?
        .existing()?
    } else if remote {
        let store = crate::OpenDalObjectStore::from_uri(location, credentials.clone())?;
        find_latest_metadata_location_in_store(&store, location)?
    } else {
        crate::iceberg::writer::load_existing_metadata_version(&crate::local_path_from_location(
            location,
        )?)?
        .map(|(version, path, meta)| path_to_file_uri(&path).map(|uri| (version, uri, meta)))
        .transpose()?
    };
    let Some((_, _, meta)) = &existing else {
        return Ok(false);
    };
    crate::iceberg::metadata::validate_iceberg_write_options(
        options,
        schema,
        Some(meta.write_data_format()?),
    )?;
    if preflight_idempotent_replay(meta, location, options)? {
        return Ok(true);
    }
    let state = prepare_commit_state(
        existing,
        None,
        CommitStorageTarget {
            store: None,
            table_dir: Path::new(location),
            table_uri: location,
            force_file_uri_location: false,
        },
        CommitWriteSpec {
            schema,
            partition_by,
            mode: IcebergCommitMode::Overwrite,
            options,
            now_ms: crate::iceberg::writer::current_timestamp_ms(),
        },
    )?;
    let rows = i64::try_from(expected_rows)
        .map_err(|_| IoError::overflow("Iceberg added row count overflow"))?;
    state.next_row_id_after(rows)?;
    Ok(true)
}

/// A write bound by INSERT must still target the same table and layout when
/// staging starts and on every attempt to publish the snapshot.
pub(crate) fn validate_bound_table(
    metadata: Option<&IcebergTableMetadata>,
    options: &SinkOptions,
) -> exn::Result<(), IoError> {
    let Some(bound) = options.iceberg_base_spec.as_ref() else {
        return Ok(());
    };
    let meta = metadata.ok_or_else(|| {
        IoError::cas_conflict(
            "Bound Iceberg table metadata is missing; the table may have been dropped",
        )
    })?;
    if bound.table_uuid.as_ref() != meta.table_uuid.as_str() {
        exn::bail!(IoError::cas_conflict(
            "Iceberg table UUID changed during write; the table may have been replaced"
        ));
    }
    let spec = meta
        .active_partition_spec()?
        .ok_or_else(|| IoError::cas_conflict("Bound Iceberg partition spec is missing"))?;
    let schema = meta.current_schema()?;
    spec.validate_for_write(schema)?;
    if bound.spec_id != spec.spec_id {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg partition spec changed from {} to {} during write",
            bound.spec_id, spec.spec_id
        )));
    }
    // Binding captures every temporal column. Even an empty map distinguishes long from time.
    if temporal_columns(&schema.fields) != options.iceberg_temporal_columns {
        exn::bail!(IoError::cas_conflict(
            "Iceberg temporal column types changed during write"
        ));
    }
    Ok(())
}

/// Returns the earliest snapshot within the recent history window whose summary carries
/// `goose.idempotency_key == idempotency_key`.
pub(crate) fn find_idempotent_snapshot<'a>(
    metadata: &'a IcebergTableMetadata,
    idempotency_key: &str,
) -> Option<&'a IcebergSnapshot> {
    let start = metadata
        .snapshots
        .len()
        .saturating_sub(MAX_IDEMPOTENCY_HISTORY_SCAN);
    metadata.snapshots[start..].iter().find(|snap| {
        snap.summary
            .get(SUMMARY_IDEMPOTENCY_KEY)
            .is_some_and(|existing| existing == idempotency_key)
    })
}

/// Builds an [`IcebergCommitResult`] representing an already-committed snapshot returned on an
/// idempotent replay.
pub(crate) fn idempotent_commit_result(
    metadata_version: u64,
    metadata: &IcebergTableMetadata,
    snap: &IcebergSnapshot,
) -> IcebergCommitResult {
    let next_row_id = snap
        .first_row_id
        .zip(snap.added_rows)
        .and_then(|(first, added)| first.checked_add(added))
        .and_then(|n| i64::try_from(n).ok())
        .or_else(|| {
            (metadata.current_snapshot_id == Some(snap.snapshot_id))
                .then_some(metadata.next_row_id)
                .flatten()
        });
    IcebergCommitResult {
        format_version: metadata.format_version as u8,
        snapshot_id: snap.snapshot_id,
        sequence_number: snap.sequence_number as i64,
        metadata_version,
        first_row_id: snap.first_row_id.map(|n| n as i64),
        next_row_id,
        committed_files: Vec::new(),
    }
}

/// Returns `true` if `expected_id` equals the table's current snapshot or is an ancestor of
/// `current_snapshot_id` connected exclusively through pure physical `replace` snapshots
/// (data-file compaction or manifest rewrite) with zero schema evolution.
pub(crate) fn is_pure_replace_chain(metadata: &IcebergTableMetadata, expected_id: i64) -> bool {
    let Some(current_id) = metadata.current_snapshot_id.filter(|&id| id >= 0) else {
        return false;
    };
    if current_id == expected_id {
        return true;
    }
    let Some(expected_snap) = metadata
        .snapshots
        .iter()
        .find(|snap| snap.snapshot_id == expected_id)
    else {
        return false;
    };
    let Some(expected_schema_id) = expected_snap.schema_id else {
        return false;
    };
    if metadata.current_schema_id != expected_schema_id {
        return false;
    }
    let mut visited = HashSet::new();
    let mut cursor = Some(current_id);
    while let Some(snap_id) = cursor {
        if snap_id == expected_id {
            return true;
        }
        if !visited.insert(snap_id) {
            return false;
        }
        let Some(snap) = metadata
            .snapshots
            .iter()
            .find(|snap| snap.snapshot_id == snap_id)
        else {
            return false;
        };
        if snap.schema_id != Some(expected_schema_id) || !is_pure_replace(snap) {
            return false;
        }
        cursor = snap.parent_snapshot_id;
    }
    false
}

fn format_cas_version(version: Option<i64>) -> String {
    match version {
        None => "empty table (version 0)".to_owned(),
        Some(id) => format!("version {id}"),
    }
}

/// Checks an optional optimistic concurrency precondition against the table's current snapshot.
///
/// When `expected` requires snapshot `E` and the table head is `C != E`, the precondition still
/// holds if `E` is an ancestor of `C` and every intervening snapshot in `(E, ..., C]` is a pure
/// physical `replace` maintenance snapshot with the exact same `schema_id` (and unchanged table
/// `current_schema_id`).
pub(crate) fn validate_expected_snapshot_id(
    metadata: Option<&IcebergTableMetadata>,
    expected: CommitPrecondition,
) -> exn::Result<(), IoError> {
    let Some(expected_id) = expected.expected_version() else {
        return Ok(());
    };
    let actual_id = metadata.and_then(|meta| meta.current_snapshot_id.filter(|&id| id >= 0));
    if actual_id == expected_id {
        return Ok(());
    }
    if let (Some(meta), Some(expected_snap_id)) = (metadata, expected_id)
        && is_pure_replace_chain(meta, expected_snap_id)
    {
        return Ok(());
    }
    exn::bail!(IoError::cas_conflict(format!(
        "CAS precondition failed: expected {}, found {}",
        format_cas_version(expected_id),
        format_cas_version(actual_id),
    )));
}

/// Validates write origin and table binding for an existing table and returns `true` if
/// `options.idempotency_key()` already matches a snapshot in recent table history.
pub(crate) fn preflight_idempotent_replay(
    metadata: &IcebergTableMetadata,
    location: &str,
    options: &SinkOptions,
) -> exn::Result<bool, IoError> {
    let Some(idempotency_key) = options.idempotency_key() else {
        return Ok(false);
    };
    check_write_origin(Some(metadata), location, options)?;
    validate_bound_table(Some(metadata), options)?;
    Ok(find_idempotent_snapshot(metadata, idempotency_key).is_some())
}

/// Returns `true` when `metadata`'s head strictly advanced past `prev_head` solely through pure
/// physical `replace` snapshots while preserving the `expected_id` logical CAS chain.
pub(crate) fn advanced_by_pure_replace(
    metadata: &IcebergTableMetadata,
    expected_id: i64,
    prev_head: Option<i64>,
) -> bool {
    let Some(current_id) = metadata.current_snapshot_id.filter(|&id| id >= 0) else {
        return false;
    };
    let Some(prev_id) = prev_head else {
        return false;
    };
    current_id != prev_id
        && is_pure_replace_chain(metadata, prev_id)
        && is_pure_replace_chain(metadata, expected_id)
}

/// Checks `options.expected_version` against a remote Iceberg location before
/// distributed workers stage or upload objects.
pub(crate) fn preflight_expected_snapshot_id(
    location: &str,
    store: &crate::OpenDalObjectStore,
    options: &SinkOptions,
    credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if options.expected_version.is_unchecked() {
        return Ok(());
    }
    let existing = match options.iceberg_catalog.as_deref() {
        Some(target) => crate::iceberg::catalog::CatalogCommit::open_with_policy(
            target,
            location,
            credentials,
            CatalogRebasePolicy {
                same_layout: false,
                expected_snapshot: options.expected_version,
                idempotency_key: options.idempotency_key(),
            },
        )?
        .existing()?,
        None => find_latest_metadata_location_in_store(store, location)?,
    };
    if let Some((_, _, meta)) = &existing
        && preflight_idempotent_replay(meta, location, options)?
    {
        return Ok(());
    }
    validate_expected_snapshot_id(
        existing.as_ref().map(|(_, _, meta)| meta),
        options.expected_version,
    )
}

pub(crate) fn prepare_commit_state(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    retry_id: Option<i64>,
    target: CommitStorageTarget<'_>,
    write: CommitWriteSpec<'_>,
) -> exn::Result<PreparedCommitState, IoError> {
    let CommitStorageTarget {
        store,
        table_dir,
        table_uri,
        force_file_uri_location,
    } = target;
    let CommitWriteSpec {
        schema,
        partition_by,
        mode,
        options,
        now_ms,
    } = write;
    check_write_origin(
        existing.as_ref().map(|(_, _, meta)| meta),
        table_uri,
        options,
    )?;
    validate_bound_table(existing.as_ref().map(|(_, _, meta)| meta), options)?;
    validate_expected_snapshot_id(
        existing.as_ref().map(|(_, _, meta)| meta),
        options.expected_version,
    )?;
    let requested_format_version = options.effective_iceberg_format_version();
    let next_snapshot_id = allocate_snapshot_id(existing.as_ref().map(|(_, _, m)| m), retry_id)?;
    let Some((version_floor, prev_meta_uri, prev_meta)) = existing else {
        let ice_schema = ir_schema_to_iceberg(schema, 0, options)?;
        validate_type_versions(&ice_schema, requested_format_version)?;
        let part_spec = Some(build_partition_spec(
            &ice_schema,
            partition_by,
            &options.iceberg_partitions,
            0,
        )?);
        let mut metadata = new_empty_metadata(
            requested_format_version,
            table_uri.to_owned(),
            now_ms,
            ice_schema.clone(),
            part_spec.clone(),
            schema.len() as i32,
        );
        apply_new_table_properties(&mut metadata, table_uri, options)?;
        crate::iceberg::writer::publish::set_new_sort_order(&mut metadata, &options.sort_order)?;
        metadata.set_write_options(options);
        metadata.apply_requested_data_format(options)?;
        return Ok(PreparedCommitState {
            metadata,
            mode,
            now_ms,
            effective_format_version: requested_format_version,
            next_version: 1,
            next_snapshot_id,
            next_seq: 1,
            parent_snapshot_id: None,
            active_schema: ice_schema,
            active_part_spec: part_spec,
            existing_entries: Vec::new(),
            prior_manifests: Vec::new(),
            prior_meta_log_entry: None,
            prior_totals: SnapshotTotals::EMPTY,
        });
    };

    let prev_ice_schema = prev_meta.current_schema()?.clone();
    let prev_part_spec = prev_meta.active_partition_spec()?;

    let bound = options.iceberg_base_spec.is_some();
    if !bound
        && (mode == IcebergCommitMode::Append
            || (partition_by.is_empty() && options.iceberg_partitions.is_empty()))
    {
        prev_part_spec
            .ok_or_else(|| IoError::invalid_sql("Missing Iceberg partition spec"))?
            .validate_for_write(&prev_ice_schema)?;
    }

    if mode == IcebergCommitMode::Append || bound {
        validate_inherited_schema(&prev_ice_schema, schema, options)?;
        let fields = prev_part_spec
            .map(|spec| spec.fields.as_slice())
            .unwrap_or_default();
        let requested = build_partition_spec(
            &prev_ice_schema,
            partition_by,
            &options.iceberg_partitions,
            0,
        )?;
        if fields.len() != requested.fields.len()
            || fields
                .iter()
                .zip(&requested.fields)
                .any(|(field, incoming)| {
                    field.source_id != incoming.source_id
                        || field.name != incoming.name
                        || !field.transform.eq_ignore_ascii_case(&incoming.transform)
                })
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg write partition columns do not match the current partition spec"
            ));
        }
    }

    let next_seq = prev_meta
        .last_sequence_number
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
    let next_ver = version_floor
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
    let parent_snap = prev_meta.current_snapshot_id.filter(|&id| id >= 0);

    let (mut prior_manifests, prior_totals) = if mode == IcebergCommitMode::Append {
        read_prior_append_state(store, table_dir, &prev_meta)?
    } else {
        (Vec::new(), SnapshotTotals::EMPTY)
    };

    let prev_meta_ts = prev_meta.last_updated_ms;
    let mut updated = prev_meta;
    if force_file_uri_location && !updated.location.starts_with("file://") {
        updated.location = table_uri.to_owned();
    }
    let minimum_version = if mode == IcebergCommitMode::Append || bound {
        2
    } else {
        options.format_version.unwrap_or(2)
    };
    let eff_ver = upgrade_table_format(&mut updated, minimum_version);
    updated.apply_requested_data_format(options)?;

    let (active_schema, active_part_spec) = if mode == IcebergCommitMode::Overwrite && !bound {
        replace_properties(&mut updated, table_uri, options)?;
        let active_schema = evolve_overwrite_schema(&mut updated, schema, options, true)?;
        let active_part_spec = evolve_overwrite_partition_spec(
            &mut updated,
            &active_schema,
            partition_by,
            &options.iceberg_partitions,
            true,
        )?;
        (active_schema, Some(active_part_spec))
    } else {
        (prev_ice_schema, updated.active_partition_spec()?.cloned())
    };
    validate_type_versions(&active_schema, eff_ver)?;
    let existing_entries = merge_candidates(store, table_dir, &updated, &mut prior_manifests)?;

    Ok(PreparedCommitState {
        metadata: updated,
        mode,
        now_ms,
        effective_format_version: eff_ver,
        next_version: next_ver,
        next_snapshot_id,
        next_seq,
        parent_snapshot_id: parent_snap,
        active_schema,
        active_part_spec,
        existing_entries,
        prior_manifests,
        prior_meta_log_entry: Some((prev_meta_ts, prev_meta_uri)),
        prior_totals,
    })
}
