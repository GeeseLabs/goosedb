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

use std::path::Path;

use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::discover_parquet_files;
use goose_io::iceberg::metadata::is_iceberg_table_dir;
use goose_ir::Schema;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;

use crate::catalog::*;
use crate::catalog_refresh::metadata_stamp;
use crate::catalog_refresh::metadata_stamp_location;
use crate::catalog_refresh::parquet_paths;
use crate::catalog_refresh::parquet_stamps;
use crate::catalog_refresh::parquet_stamps_with_limit;

fn primary_location(locations: &[String]) -> String {
    if locations.len() == 1 {
        locations[0].clone()
    } else {
        locations[0]
            .rsplit_once('/')
            .map(|(dir, _)| dir.to_owned())
            .unwrap_or_else(|| locations[0].clone())
    }
}

impl ControlCatalog {
    pub fn register_parquet(
        &self,
        name: impl Into<String>,
        paths: Vec<PathBuf>,
    ) -> exn::Result<TableRecord, ControlError> {
        self.register_parquet_paths(name.into(), paths, Default::default())
    }

    fn register_parquet_paths(
        &self,
        name: String,
        paths: Vec<PathBuf>,
        options: goose_ir::SinkOptions,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        for path in &paths {
            self.check_read_location(&path.to_string_lossy())?;
        }
        if paths.is_empty() {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Parquet table registration requires at least one file path",
            )));
        }
        let location = if paths.len() == 1 {
            paths[0].clone()
        } else {
            paths[0]
                .parent()
                .filter(|parent| self.check_read_location(&parent.to_string_lossy()).is_ok())
                .map(Path::to_path_buf)
                .unwrap_or_else(|| paths[0].clone())
        };
        self.open_parquet(
            name,
            location,
            parquet_paths(&paths)?,
            Vec::new(),
            paths,
            options,
        )
    }

    pub(crate) fn open_parquet(
        &self,
        name_s: String,
        location: PathBuf,
        paths: Vec<PathBuf>,
        partition_by: Vec<String>,
        roots: Vec<PathBuf>,
        options: goose_ir::SinkOptions,
    ) -> exn::Result<TableRecord, ControlError> {
        self.check_read_location(&location.to_string_lossy())?;
        for path in &paths {
            self.check_read_location(&path.to_string_lossy())?;
        }
        if paths.is_empty() {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Parquet table registration requires at least one file path",
            )));
        }
        let files = parquet_stamps(&paths)?;
        let roots: Vec<_> = roots
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let directory = match roots.as_slice() {
            [root] => Some(root.clone()),
            _ => None,
        };
        let src = Arc::new(
            ParquetTableSource::open(name_s.clone(), paths.clone())
                .map_err(ControlError::from_io)?,
        );
        let record = TableRecord::new(
            name_s.clone(),
            TableKind::Parquet,
            location.to_string_lossy().to_string(),
            paths
                .iter()
                .map(|p| p.to_string_lossy().to_string())
                .collect(),
            Registration::Parquet {
                roots,
                files: Some(files),
                credentials: Default::default(),
            },
            src.schema(),
        )
        .with_partitions(partition_by)
        .with_source_stats(src.as_ref());

        self.publish_parquet_source(record, src, options, directory.as_deref())
    }

    /// Registers one or more local paths or remote object-storage URIs (`s3://`, `gs://`, `az://`,
    /// `http(s)://`, `file://`) as a Parquet table.
    pub fn register_parquet_locations(
        &self,
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        self.register_parquet_locations_with_options(
            name.into(),
            locations,
            credentials,
            Default::default(),
            None,
        )
    }

    pub(crate) fn register_parquet_locations_with_options(
        &self,
        name_s: String,
        locations: Vec<String>,
        credentials: StorageCredentials,
        options: goose_ir::SinkOptions,
        probes: Option<&Arc<asyncband::semaphore::Semaphore>>,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        let credentials = self.scope_credentials(credentials);
        for location in &locations {
            self.check_read_location(location)?;
        }
        if locations.is_empty() {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Parquet table registration requires at least one file path or URI",
            )));
        }
        if !locations
            .iter()
            .any(|l| goose_io::is_remote_uri(l) || goose_io::contains_glob(l))
        {
            let paths = locations
                .into_iter()
                .map(|loc| goose_io::local_path_from_location(&loc))
                .collect::<exn::Result<Vec<_>, _>>()
                .map_err(ControlError::from_io)?;
            return self.register_parquet_paths(name_s, paths, options);
        }
        let src = Arc::new(
            ParquetTableSource::open_locations(
                name_s.clone(),
                locations.clone(),
                credentials.clone(),
            )
            .map_err(ControlError::from_io)?,
        );
        let directory = match locations.as_slice() {
            [root] => Some(root.clone()),
            _ => None,
        };
        let keys = src.keys().to_vec();
        let files = parquet_stamps_with_limit(probes, &keys, &credentials)?;
        let location = primary_location(&locations);
        let partition_by = src.partition_columns();
        let record = TableRecord::new(
            name_s.clone(),
            TableKind::Parquet,
            location,
            keys,
            Registration::Parquet {
                roots: locations,
                files,
                credentials,
            },
            src.schema(),
        )
        .with_partitions(partition_by)
        .with_source_stats(src.as_ref());

        self.publish_parquet_source(record, src, options, directory.as_deref())
    }

    fn publish_parquet_source(
        &self,
        record: TableRecord,
        src: Arc<ParquetTableSource>,
        options: goose_ir::SinkOptions,
        directory: Option<&str>,
    ) -> exn::Result<TableRecord, ControlError> {
        let sink_target = directory.is_some().then(|| goose_sql::SinkTableTarget {
            path: record.location.clone(),
            format: goose_ir::SinkFormat::Parquet,
            partition_by: record.partition_by.clone(),
            options,
        });
        let mut state = self.state.write();
        state
            .session
            .register_parquet_source(record.name.clone(), src, sink_target, directory);
        state.remember_registration(&record);
        Ok(record)
    }

    pub fn register_iceberg(
        &self,
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        self.check_read_location(&table_dir.as_ref().to_string_lossy())?;
        let name_s = name.into();
        let dir_path = table_dir.as_ref().to_path_buf();
        let metadata = metadata_stamp(&dir_path)?;
        let src = Arc::new(
            IcebergTableSource::open_location(
                name_s.clone(),
                &dir_path.to_string_lossy(),
                snapshot_id,
                self.scope_credentials(Default::default()),
            )
            .map_err(ControlError::from_io)?,
        );
        self.commit_iceberg_source(
            name_s,
            dir_path.to_string_lossy().to_string(),
            snapshot_id,
            Registration::Iceberg {
                pinned: snapshot_id,
                metadata: Some(metadata),
                credentials: Default::default(),
            },
            src,
        )
    }

    /// Registers an Iceberg table from a local path or remote metadata URI (`s3://`, `gs://`,
    /// `az://`, `http(s)://`).
    pub fn register_iceberg_location(
        &self,
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        self.register_iceberg_with_limit(name, location, snapshot_id, credentials, None)
    }

    pub(crate) fn register_iceberg_with_limit(
        &self,
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: goose_io::credentials::StorageCredentials,
        probes: Option<&Arc<asyncband::semaphore::Semaphore>>,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        let credentials = self.scope_credentials(credentials);
        self.check_read_location(location)?;
        if !goose_io::is_remote_uri(location) {
            let path =
                goose_io::local_path_from_location(location).map_err(ControlError::from_io)?;
            return self.register_iceberg(name, &path, snapshot_id);
        }
        let name_s = name.into();
        let src = Arc::new(
            IcebergTableSource::open_location(
                name_s.clone(),
                location,
                snapshot_id,
                credentials.clone(),
            )
            .map_err(ControlError::from_io)?,
        );
        let metadata = match src.metadata_location() {
            Some(path) => metadata_stamp_location(probes, path, src.object_store(), &credentials)?,
            None => None,
        };
        self.commit_iceberg_source(
            name_s,
            location.to_owned(),
            snapshot_id,
            Registration::Iceberg {
                pinned: snapshot_id,
                metadata,
                credentials,
            },
            src,
        )
    }

    fn commit_iceberg_source(
        &self,
        name_s: String,
        location: String,
        snapshot_id: Option<i64>,
        registration: Registration,
        src: Arc<IcebergTableSource>,
    ) -> exn::Result<TableRecord, ControlError> {
        let partition_by = src.partition_columns();
        let record = TableRecord::new(
            name_s.clone(),
            TableKind::Iceberg,
            location.clone(),
            vec![location],
            registration,
            src.schema(),
        )
        .with_partitions(partition_by.clone())
        .with_snapshot(
            snapshot_id.or_else(|| src.current_snapshot_id()),
            Some(src.format_version()),
        )
        .with_source_stats(src.as_ref());

        let sink_target =
            if snapshot_id.is_some() || record.location.trim_end_matches('/').ends_with(".json") {
                None
            } else {
                src.writable_options()
                    .map_err(ControlError::from_io)?
                    .map(
                        |mut options| -> exn::Result<goose_sql::SinkTableTarget, ControlError> {
                            options
                                .normalize_iceberg_write_options()
                                .map_err(|e| ControlError::invalid_sql(e.to_string()))?;
                            Ok(goose_sql::SinkTableTarget {
                                path: record.location.clone(),
                                format: goose_ir::SinkFormat::Iceberg,
                                partition_by,
                                options,
                            })
                        },
                    )
                    .transpose()?
            };
        let mut state = self.state.write();
        state.session.register_table_with_sink_target(
            name_s,
            src as Arc<dyn TableSource>,
            sink_target,
        );
        state.remember_registration(&record);
        Ok(record)
    }

    /// Registers or refreshes a table committed by an ETL sink (`CTAS` / `INSERT INTO` / `INSERT
    /// OVERWRITE`) at either a local path or remote object-storage URI.
    pub(crate) fn register_goose_table(
        &self,
        name: String,
        location: &str,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        self.check_read_location(location)?;
        let credentials = self.scope_credentials(credentials);
        // Pin the local generation before opening. A replacement during or after open
        // must never let a pinned reader populate the replacement's cache entry.
        let revision = crate::result_cache::local_goose_revision(location);
        let source = goose_io::BuiltinFileFormat::Goose
            .open(
                &name,
                location,
                credentials.clone(),
                None,
                None,
                Default::default(),
            )
            .map_err(ControlError::from_io)?;
        let goose_vector::source::TableStorage::Goose(keys) = source.storage() else {
            exn::bail!(ControlError::internal("Expected GooseTableSource"));
        };
        let keys = keys.to_vec();
        let options = source
            .append_options()
            .map_err(ControlError::from_io)?
            .unwrap_or_default();
        Ok(Self::register_goose_source(
            &mut self.state.write(),
            name,
            location,
            source,
            keys,
            options,
            credentials,
            revision,
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "registration helper passes typed table metadata into the state write lock"
    )]
    fn register_goose_source(
        state: &mut CatalogState,
        name: String,
        location: &str,
        source: Arc<dyn goose_io::TableSource>,
        keys: Vec<String>,
        options: goose_ir::SinkOptions,
        credentials: goose_io::credentials::StorageCredentials,
        revision: Option<String>,
    ) -> TableRecord {
        let mut record = TableRecord::new(
            name.clone(),
            TableKind::Goose,
            location.to_owned(),
            keys,
            Registration::Goose { credentials },
            source.schema(),
        )
        .with_source_stats(source.as_ref());
        if let Some(revision) = revision {
            record.revision = revision;
        }
        state.session.register_table_with_sink_target(
            &name,
            source,
            Some(goose_sql::SinkTableTarget {
                path: location.to_owned(),
                format: SinkFormat::Goose,
                partition_by: Vec::new(),
                options,
            }),
        );
        state.remember_registration(&record);
        record
    }

    pub(crate) fn refresh_optimized_target(
        &self,
        target: &goose_session::context::OptimizeLocation,
    ) -> exn::Result<(), ControlError> {
        let mut state = self.state.write();
        state
            .session
            .refresh_optimized_target(target)
            .map_err(ControlError::from_dataframe)?;
        state.registrations.retain(|_, record| {
            matches!(
                record.registration,
                Registration::Iceberg {
                    pinned: Some(_),
                    ..
                }
            ) || !goose_io::same_storage_location(&record.location, &target.location)
        });
        Ok(())
    }

    pub fn register_sink_location(
        &self,
        name: impl Into<String>,
        target_location: &str,
        format: SinkFormat,
        partition_by: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        self.register_sink_location_with_options(
            name,
            target_location,
            format,
            partition_by,
            credentials,
            Default::default(),
        )
    }

    pub(crate) fn register_sink_location_with_options(
        &self,
        name: impl Into<String>,
        target_location: &str,
        format: SinkFormat,
        partition_by: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
        options: goose_ir::SinkOptions,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        let credentials = self.scope_credentials(credentials);
        self.check_read_location(target_location)?;
        let canonical_name = name.into();
        let trimmed = target_location.trim_end_matches('/');
        match format {
            SinkFormat::Memory => exn::bail!(ControlError::invalid_sql(
                "Memory sink requires TEMP execution"
            )),
            SinkFormat::Goose => self.register_goose_table(canonical_name, trimmed, credentials),
            SinkFormat::Iceberg => {
                self.register_iceberg_location(canonical_name, trimmed, None, credentials)
            }
            SinkFormat::Parquet if !goose_io::is_remote_uri(trimmed) => {
                let path =
                    goose_io::local_path_from_location(trimmed).map_err(ControlError::from_io)?;
                let files = discover_parquet_files(&path).map_err(ControlError::from_io)?;
                self.open_parquet(
                    canonical_name,
                    path.clone(),
                    files,
                    partition_by,
                    vec![path],
                    options,
                )
            }
            SinkFormat::Parquet => self.register_parquet_locations_with_options(
                canonical_name,
                vec![trimmed.to_owned()],
                credentials,
                options,
                None,
            ),
            SinkFormat::Jsonl | SinkFormat::Csv => {
                self.register_text_locations(canonical_name, vec![trimmed.to_owned()], credentials)
            }
            SinkFormat::Custom(driver) => {
                let location = target_location.trim();
                let source = {
                    let session = self.read_session();
                    goose_io::open_with_format(
                        &canonical_name,
                        location,
                        &driver,
                        &options.format_options,
                        credentials.clone(),
                        session.format_registry(),
                    )
                    .map_err(ControlError::from_io)?
                };
                let record = TableRecord::new(
                    canonical_name.clone(),
                    TableKind::Custom,
                    location.to_owned(),
                    vec![location.to_owned()],
                    Registration::Custom { credentials },
                    source.schema(),
                )
                .with_partitions(partition_by.clone())
                .with_source_stats(source.as_ref());
                let target = SinkTableTarget {
                    path: location.to_owned(),
                    format: SinkFormat::Custom(driver),
                    partition_by,
                    options,
                };
                let mut state = self.state.write();
                state
                    .session
                    .register_table_with_sink_target(canonical_name, source, Some(target));
                state.remember_registration(&record);
                Ok(record)
            }
        }
    }

    pub fn register_memory(
        &self,
        name: impl Into<String>,
        schema: Schema,
        batches: Vec<RowVector>,
    ) -> TableRecord {
        let _context = self.read_session().global_context().enter();
        let name_s = name.into();
        let mut state = self.state.write();
        state
            .session
            .register_memory(name_s.clone(), schema.clone(), batches);
        Self::update_memory_record(&mut state, name_s, &schema, TableKind::Memory)
    }

    pub(crate) fn commit_temp_sink(
        &self,
        spec: &goose_ir::SinkSpec,
        schema: Schema,
        batches: Vec<RowVector>,
    ) -> exn::Result<(String, goose_vector::SinkCommitInfo), ControlError> {
        let mut state = self.state.write();
        let (name, info) = state
            .session
            .commit_temp_sink(spec, schema.clone(), batches)
            .map_err(ControlError::from_dataframe)?;
        Self::update_memory_record(&mut state, name.clone(), &schema, TableKind::Temp);
        Ok((name, info))
    }

    fn update_memory_record(
        state: &mut CatalogState,
        name_s: String,
        schema: &Schema,
        kind: TableKind,
    ) -> TableRecord {
        let (rows, bytes) = {
            let ts = state.session.catalog().get(&name_s);
            (
                ts.and_then(|t| {
                    t.estimated_row_count()
                        .map(goose_ir::stats::Estimate::costing_value)
                }),
                ts.and_then(|t| t.estimated_size_bytes()),
            )
        };
        let location = if kind == TableKind::Temp {
            format!("memory://{name_s}")
        } else {
            "memory://".into()
        };
        let record = TableRecord::new(name_s, kind, location, vec![], Registration::Other, schema)
            .with_stats(rows, bytes);
        state.remember_registration(&record);
        record
    }

    /// Registers one or more CSV, TSV, or JSONL/NDJSON files, directories, or glob patterns
    /// (local or remote object storage) as a read-only analytical table.
    pub fn register_text_locations(
        &self,
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        let credentials = self.scope_credentials(credentials);
        for location in &locations {
            self.check_read_location(location)?;
        }
        let name_s = name.into();
        let src = Arc::new(
            goose_io::TextTableSource::open_locations(
                name_s.clone(),
                locations.clone(),
                credentials.clone(),
            )
            .map_err(ControlError::from_io)?,
        );
        let kind = match src.format() {
            goose_io::TextFormat::Csv => TableKind::Csv,
            goose_io::TextFormat::Tsv => TableKind::Tsv,
            goose_io::TextFormat::Jsonl => TableKind::Jsonl,
        };
        let location = primary_location(&locations);
        let record = TableRecord::new(
            name_s.clone(),
            kind,
            location,
            src.keys().to_vec(),
            Registration::Text { credentials },
            src.schema(),
        )
        .with_partitions(src.partition_columns())
        .with_source_stats(src.as_ref());
        let mut state = self.state.write();
        state.session.register_table_with_sink_target(
            name_s.clone(),
            src as Arc<dyn TableSource>,
            None,
        );
        state.remember_registration(&record);
        Ok(record)
    }

    /// Auto-detects format from a local path, glob pattern, or remote object-storage URI
    /// (Iceberg dir with `metadata/`, `.parquet`, `.csv`/`.tsv`/`.jsonl`/`.ndjson`).
    pub fn register_location(
        &self,
        name: impl Into<String>,
        location: &str,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<TableRecord, ControlError> {
        let _context = self.read_session().global_context().enter();
        if goose_io::goose_db::is_goose_location(location) {
            return self.register_goose_table(name.into(), location, credentials);
        }
        let credentials = self.scope_credentials(credentials);
        self.check_read_location(location)?;
        if goose_io::contains_glob(location) {
            let expanded = goose_io::expand_locations_with_roots(
                &[location.to_owned()],
                &credentials,
                None::<fn(&str) -> bool>,
            )
            .map_err(ControlError::from_io)?;
            if expanded
                .first()
                .is_some_and(|e| goose_io::is_text_data_extension(&e.uri))
            {
                return self.register_text_locations(name, vec![location.to_owned()], credentials);
            }
            return self.register_parquet_locations(name, vec![location.to_owned()], credentials);
        }
        if goose_io::is_remote_uri(location) {
            if goose_io::is_text_data_extension(location) {
                return self.register_text_locations(name, vec![location.to_owned()], credentials);
            }
            if location.trim_end_matches('/').ends_with(".json") {
                return self.register_iceberg_location(name, location, None, credentials);
            }
            // Check if remote prefix is an Iceberg table directory.
            let store = goose_io::OpenDalObjectStore::from_uri(location, credentials.clone())
                .map_err(ControlError::from_io)?;
            if goose_io::iceberg::metadata::find_latest_metadata_location_in_store(&store, location)
                .map_err(ControlError::from_io)?
                .is_some()
            {
                return self.register_iceberg_location(name, location, None, credentials);
            }
            return self.register_parquet_locations(name, vec![location.to_owned()], credentials);
        }
        let path = goose_io::local_path_from_location(location).map_err(ControlError::from_io)?;
        if path.is_dir() {
            if is_iceberg_table_dir(&path) {
                return self.register_iceberg(name, &path, None);
            }
            let pq_files = discover_parquet_files(&path).map_err(ControlError::from_io)?;
            if !pq_files.is_empty() {
                return self.register_parquet_locations(
                    name,
                    vec![path.to_string_lossy().into_owned()],
                    Default::default(),
                );
            }
            let text_expanded = goose_io::expand_locations_with_roots(
                &[path.to_string_lossy().into_owned()],
                &Default::default(),
                Some(goose_io::is_text_data_extension),
            )
            .map_err(ControlError::from_io)?;
            if !text_expanded.is_empty() {
                return self.register_text_locations(
                    name,
                    vec![path.to_string_lossy().into_owned()],
                    Default::default(),
                );
            }
            return Err(exn::Exn::new(ControlError::invalid_sql(format!(
                "Directory '{}' contains neither an Iceberg metadata/ directory nor supported data files",
                path.display()
            ))));
        }
        if path.is_file() {
            if path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("json"))
            {
                return self.register_iceberg_location(name, location, None, credentials);
            }
            if goose_io::is_text_data_extension(location) {
                return self.register_text_locations(
                    name,
                    vec![location.to_owned()],
                    Default::default(),
                );
            }
            return self.register_parquet(name, vec![path.to_path_buf()]);
        }
        Err(exn::Exn::new(ControlError::table_not_found(format!(
            "Path does not exist: {}",
            path.display()
        ))))
    }
}
