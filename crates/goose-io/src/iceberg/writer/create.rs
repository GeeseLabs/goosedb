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

//! Creation of empty tables, or replacement of an existing table's schema, without a snapshot.

use std::path::Path;

use goose_ir::Schema;
use goose_ir::SinkOptions;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::rest_table::LoadedRestTable;
use crate::iceberg::rest_table::RestTable;
use crate::iceberg::rest_table::UNASSIGNED_LOCATION;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::commit::validate_format_version;
use crate::iceberg::writer::prepare::apply_new_table_properties;
use crate::iceberg::writer::prepare::check_write_origin;
use crate::iceberg::writer::prepare::new_empty_metadata;
use crate::iceberg::writer::prepare::upgrade_table_format;
use crate::iceberg::writer::prepare::validate_bound_table;
use crate::iceberg::writer::prepare::validate_expected_snapshot_id;
use crate::iceberg::writer::publish::current_timestamp_ms;
use crate::iceberg::writer::publish::load_existing_metadata_version;
use crate::iceberg::writer::publish::serialize_iceberg_metadata_json;
use crate::iceberg::writer::publish::write_metadata_and_hint;
use crate::iceberg::writer::publish::write_remote_metadata_and_hint;
use crate::iceberg::writer::schema::build_partition_spec;
use crate::iceberg::writer::schema::evolve_overwrite_partition_spec;
use crate::iceberg::writer::schema::evolve_overwrite_schema;
use crate::iceberg::writer::schema::ir_schema_to_iceberg;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;

impl RestTable {
    /// Create an empty CTAS target and retain the revision assigned by this POST.
    pub fn create_assigned(
        &self,
        schema: &Schema,
        partition_by: &[String],
        options: &SinkOptions,
    ) -> exn::Result<LoadedRestTable, IoError> {
        if options.iceberg_catalog.as_deref() != Some(&self.bind(None)) {
            exn::bail!(IoError::cas_conflict(
                "Expected an absent Iceberg REST table"
            ));
        }
        let built = build_empty_table_metadata(
            None,
            EmptyTableBuildSpec {
                table_uri: UNASSIGNED_LOCATION.to_owned(),
                options,
                force_file_uri_location: false,
                schema,
                partition_by,
                format_version: validate_create_options(options, schema)?,
                replace: false,
                now_ms: current_timestamp_ms(),
                conflict_label: &self.label(),
            },
        )?;
        self.create_unlocated(&serialize_iceberg_metadata_json(&built.metadata, None)?)
    }
}

fn validate_create_options(options: &SinkOptions, schema: &Schema) -> exn::Result<u8, IoError> {
    let version = options.effective_iceberg_format_version();
    validate_format_version(version)?;
    crate::iceberg::metadata::validate_iceberg_write_options(options, schema, None)?;
    Ok(version)
}

impl IcebergTableWriter {
    /// Creates an empty Apache Iceberg v2 or v3 table at a local path or remote object-storage URI
    /// (`s3://`, `gs://`, `az://`), writing an initial `metadata/v1.metadata.json` with zero
    /// snapshots so immediate `SELECT`, `DESCRIBE`, `INSERT INTO`, and external readers work.
    ///
    /// Returns the published metadata file URI or local path string.
    pub fn create_empty_table_location(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        format_version: u8,
        replace: bool,
        credentials: &StorageCredentials,
    ) -> exn::Result<String, IoError> {
        Self::create_empty_table_with_options(
            location,
            schema,
            partition_by,
            &SinkOptions::default().with_format_version(format_version),
            replace,
            credentials,
        )
    }

    /// Like [`Self::create_empty_table_location`], with every write option. An empty `location`
    /// leaves the choice to the REST catalog that `options` binds.
    pub fn create_empty_table_with_options(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        options: &SinkOptions,
        replace: bool,
        credentials: &StorageCredentials,
    ) -> exn::Result<String, IoError> {
        let format_version = validate_create_options(options, schema)?;
        if replace && !location.is_empty() {
            crate::validate_dataset_ancestors(location, credentials)?;
        }
        let now_ms = current_timestamp_ms();

        if let Some(target) = &options.iceberg_catalog {
            let catalog =
                crate::iceberg::catalog::CatalogCommit::open(target, location, credentials)?
                    .with_write_origin(&options.write_origin);
            let remote = is_remote_uri(location);
            // A REST catalog owns the recorded location, whatever its spelling.
            let force_file_uri_location =
                !remote && target.kind != goose_ir::plan::IcebergCatalogKind::Rest;
            let table_uri = if location.is_empty() {
                UNASSIGNED_LOCATION.to_owned()
            } else if remote {
                location.trim_end_matches('/').to_owned()
            } else {
                path_to_file_uri(&local_path_from_location(location)?)?
            };
            let built = build_empty_table_metadata(
                catalog.existing()?,
                EmptyTableBuildSpec {
                    table_uri,
                    options,
                    force_file_uri_location,
                    schema,
                    partition_by,
                    format_version,
                    replace,
                    now_ms,
                    conflict_label: &redact_uri(location),
                },
            )?;
            return catalog.publish(serialize_iceberg_metadata_json(
                &built.metadata,
                built.prior_log,
            )?);
        }

        if !is_remote_uri(location) {
            let table_dir = local_path_from_location(location)?;
            let _lock = lock_sink_target(&table_dir)?;
            let existing = match load_existing_metadata_version(&table_dir)? {
                Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
                None => None,
            };
            let table_uri = path_to_file_uri(&table_dir)?;
            let BuiltTableMetadata {
                next_ver,
                metadata,
                prior_log,
            } = build_empty_table_metadata(
                existing,
                EmptyTableBuildSpec {
                    table_uri,
                    options,
                    force_file_uri_location: true,
                    schema,
                    partition_by,
                    format_version,
                    replace,
                    now_ms,
                    conflict_label: &table_dir.display().to_string(),
                },
            )?;
            if next_ver == 1 {
                ensure_directories(&table_dir, Path::new("data"))?;
                ensure_directories(&table_dir, Path::new("metadata"))?;
            }
            write_metadata_and_hint(&table_dir.join("metadata"), next_ver, &metadata, prior_log)?;
            return Ok(table_dir
                .join("metadata")
                .join(format!("v{next_ver}.metadata.json"))
                .to_string_lossy()
                .into_owned());
        }

        let base_uri = location.trim_end_matches('/').to_owned();
        let store = OpenDalObjectStore::from_uri(&base_uri, credentials.clone())?;
        let existing = find_latest_metadata_location_in_store(&store, &base_uri)?;
        let BuiltTableMetadata {
            next_ver,
            metadata,
            prior_log,
        } = build_empty_table_metadata(
            existing,
            EmptyTableBuildSpec {
                table_uri: base_uri.clone(),
                options,
                force_file_uri_location: false,
                schema,
                partition_by,
                format_version,
                replace,
                now_ms,
                conflict_label: &redact_uri(&base_uri),
            },
        )?;
        write_remote_metadata_and_hint(&store, &base_uri, &metadata, next_ver, prior_log, None)
    }
}

struct EmptyTableBuildSpec<'a> {
    options: &'a SinkOptions,
    table_uri: String,
    force_file_uri_location: bool,
    schema: &'a Schema,
    partition_by: &'a [String],
    format_version: u8,
    replace: bool,
    now_ms: i64,
    conflict_label: &'a str,
}

struct BuiltTableMetadata {
    next_ver: u64,
    metadata: IcebergTableMetadata,
    prior_log: Option<(i64, String)>,
}

fn build_empty_table_metadata(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    spec: EmptyTableBuildSpec<'_>,
) -> exn::Result<BuiltTableMetadata, IoError> {
    if !spec.options.commit_properties.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "Iceberg snapshot summary properties require a snapshot commit"
        ));
    }
    validate_bound_table(existing.as_ref().map(|(_, _, meta)| meta), spec.options)?;
    validate_expected_snapshot_id(
        existing.as_ref().map(|(_, _, meta)| meta),
        spec.options.expected_version,
    )?;
    if let Some((prev_ver, prev_uri, prev_meta)) = existing {
        if !spec.replace {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at '{}'",
                spec.conflict_label
            ))));
        }
        check_write_origin(Some(&prev_meta), &spec.table_uri, spec.options)?;
        let prev_ts = prev_meta.last_updated_ms;
        let next_ver = prev_ver
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
        let mut updated = prev_meta;
        crate::iceberg::writer::prepare::replace_properties(
            &mut updated,
            &spec.table_uri,
            spec.options,
        )?;
        updated.apply_requested_data_format(spec.options)?;
        upgrade_table_format(&mut updated, spec.options.format_version.unwrap_or(2));
        if spec.force_file_uri_location && !updated.location.starts_with("file://") {
            updated.location = spec.table_uri;
        }
        let new_schema = evolve_overwrite_schema(&mut updated, spec.schema, spec.options, true)?;
        let _ = evolve_overwrite_partition_spec(
            &mut updated,
            &new_schema,
            spec.partition_by,
            &spec.options.iceberg_partitions,
            false,
        )?;
        updated.current_snapshot_id = None;
        updated.last_updated_ms = spec.now_ms;
        Ok(BuiltTableMetadata {
            next_ver,
            metadata: updated,
            prior_log: Some((prev_ts, prev_uri)),
        })
    } else {
        let ice_schema = ir_schema_to_iceberg(spec.schema, 0, spec.options)?;
        let part_spec = build_partition_spec(
            &ice_schema,
            spec.partition_by,
            &spec.options.iceberg_partitions,
            0,
        )?;
        let mut metadata = new_empty_metadata(
            spec.format_version,
            spec.table_uri.clone(),
            spec.now_ms,
            ice_schema,
            Some(part_spec),
            spec.schema.len() as i32,
        );
        apply_new_table_properties(&mut metadata, &spec.table_uri, spec.options)?;
        crate::iceberg::writer::publish::set_new_sort_order(
            &mut metadata,
            &spec.options.sort_order,
        )?;
        metadata.set_write_options(spec.options);
        metadata.apply_requested_data_format(spec.options)?;
        Ok(BuiltTableMetadata {
            next_ver: 1,
            metadata,
            prior_log: None,
        })
    }
}
