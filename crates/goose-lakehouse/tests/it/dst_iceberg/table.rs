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

//! The table under test, through each way GooseDB publishes an Iceberg commit, and the
//! properties every history of it must keep.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_io::IoError;
use goose_io::OpenDalObjectStore;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::iceberg::CatalogTableTarget;
use goose_lakehouse::iceberg::CompactionGroupTask;
use goose_lakehouse::iceberg::DataCompactionConfig;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::OrphanFilesReport;
use goose_lakehouse::iceberg::cleanup_aborted_remote_compaction;
use goose_lakehouse::iceberg::commit_data_compaction_catalog;
use goose_lakehouse::iceberg::commit_data_compaction_location;
use goose_lakehouse::iceberg::execute_compaction_group_location;
use goose_lakehouse::iceberg::manifest::read_manifest_file_from_store;
use goose_lakehouse::iceberg::manifest::read_manifest_list_from_store;
use goose_lakehouse::iceberg::plan_data_compaction_catalog;
use goose_lakehouse::iceberg::plan_data_compaction_location;
use goose_lakehouse::iceberg::remote_compaction_staging_dir;
use goose_lakehouse::iceberg::remove_orphan_files_catalog;
use goose_lakehouse::iceberg::remove_orphan_files_location;
use goose_lakehouse::iceberg::rest_table::RestTable;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::world::BUCKET;
use super::world::World;

const NAMESPACE: &str = "ns";
const TABLE: &str = "events";
/// Runs of a whole statement that lost its commit to another writer.
const STATEMENT_ATTEMPTS: usize = 4;

pub type Outcome<T> = Result<T, ErrorCode>;

/// How a commit becomes visible.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publication {
    /// A conditional write of the next numbered metadata file.
    Store,
    /// A conditional replacement of a pointer object.
    Pointer,
    /// A commit to an Iceberg REST catalog.
    Rest,
}

pub const PUBLICATIONS: [Publication; 3] =
    [Publication::Store, Publication::Pointer, Publication::Rest];

/// The table as one actor, or the operator, reaches it.
pub struct Client<'a> {
    pub world: &'a World,
    pub publication: Publication,
    actor: Option<usize>,
    location: String,
    credentials: StorageCredentials,
}

fn schema() -> Schema {
    Schema::new(vec![Field::new("id", DataType::Int64, false)])
}

/// Writes the rows of one batch to a local file, as a query does before it commits.
pub fn stage(dir: &Path, name: &str, ids: &[i64]) -> IcebergStagedFile {
    let ids: Vec<_> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &ids).unwrap();
    let rows = RowVector::new(Arc::new(schema()), vec![column]).unwrap();
    let staged_path = dir.join(name);
    write_parquet_file(&staged_path, &schema(), &[rows], 1024).unwrap();
    IcebergStagedFile {
        relative_name: name.to_owned(),
        partition_values: HashMap::new(),
        rows_written: ids.len() as u64,
        bytes_written: staged_path.metadata().unwrap().len(),
        staged_path,
        remote_uri: None,
        precomputed_stats: None,
    }
}

impl<'a> Client<'a> {
    pub fn new(world: &'a World, publication: Publication, actor: Option<usize>) -> Self {
        Self {
            world,
            publication,
            actor,
            location: format!("s3://{BUCKET}/warehouse/{NAMESPACE}/{TABLE}"),
            credentials: world.credentials(actor),
        }
    }

    /// Object key of a file in the table directory.
    pub fn key(&self, relative: &str) -> String {
        format!("warehouse/{NAMESPACE}/{TABLE}/{relative}")
    }

    fn pointers(&self) -> Result<S3CasCatalogAdapter, exn::Exn<IoError>> {
        S3CasCatalogAdapter::open(
            &format!("s3://{BUCKET}/warehouse"),
            self.credentials.clone(),
        )
    }

    fn rest_table(&self) -> RestTable {
        let client = self.world.rest_client(self.actor);
        RestTable::new(client, vec![NAMESPACE.into()], TABLE)
    }

    /// Binds a statement to the current table, as planning it does.
    fn bind(&self) -> Result<(SinkOptions, StorageCredentials), exn::Exn<IoError>> {
        let mut options = SinkOptions::default();
        let mut credentials = self.credentials.clone();
        match self.publication {
            Publication::Store => {}
            Publication::Pointer => {
                let namespace = [NAMESPACE.to_owned()];
                let bound = self
                    .pointers()?
                    .bind_write(&namespace, TABLE, &self.location, true)?;
                options.iceberg_catalog = Some(Box::new(bound));
            }
            Publication::Rest => {
                let table = self.rest_table();
                let bound = table.bind(table.load()?.as_ref());
                credentials = table.write_credentials(&self.location, |_| Ok(credentials))?;
                options.iceberg_catalog = Some(Box::new(bound));
            }
        }
        Ok((options, credentials))
    }

    /// Creates the empty table.
    pub fn create(&self) {
        let (options, credentials) = self.bind().unwrap();
        IcebergTableWriter::create_empty_table_with_options(
            &self.location,
            &schema(),
            &[],
            &options,
            false,
            &credentials,
        )
        .unwrap();
    }

    /// Appends a staged file. Like a client of the engine, it runs the statement again when
    /// the commit definitely lost to another writer.
    pub fn append(&self, file: &IcebergStagedFile) -> Outcome<i64> {
        let statement = || {
            let (options, credentials) = self.bind()?;
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &self.location,
                &schema(),
                &[],
                std::slice::from_ref(file),
                SinkWriteMode::Append,
                &options,
                &credentials,
            )
        };
        let mut outcome = statement();
        for _ in 1..STATEMENT_ATTEMPTS {
            if !matches!(&outcome, Err(error) if error.code == ErrorCode::CasConflict) {
                break;
            }
            outcome = statement();
        }
        outcome
            .map(|commit| commit.snapshot_id)
            .map_err(|error| error.code)
    }

    fn target(&self) -> Result<Option<CatalogTableTarget>, exn::Exn<IoError>> {
        Ok(match self.publication {
            Publication::Store => None,
            Publication::Pointer => Some(CatalogTableTarget::S3Cas(S3CasTableTarget {
                warehouse: self.pointers()?.warehouse().to_owned(),
                namespace: vec![NAMESPACE.into()],
                name: TABLE.into(),
            })),
            Publication::Rest => Some(CatalogTableTarget::Rest(Box::new(self.rest_table()))),
        })
    }

    /// Compacts all data files once and cleans up like `OPTIMIZE` when that fails. Returns the
    /// new snapshot, or none when there was nothing to compact.
    pub fn optimize(&self) -> Outcome<Option<i64>> {
        self.try_optimize().map_err(|error| error.code)
    }

    fn try_optimize(&self) -> Result<Option<i64>, exn::Exn<IoError>> {
        let config = DataCompactionConfig {
            force_rewrite_all: true,
            ..DataCompactionConfig::default()
        };
        let (location, credentials) = (&self.location, &self.credentials);
        let target = self.target()?;
        let plan = match &target {
            Some(target) => plan_data_compaction_catalog(location, target, &config, credentials)?,
            None => plan_data_compaction_location(location, &config, credentials)?,
        };
        if plan.groups.is_empty() {
            return Ok(None);
        }
        let run_id = goose_io::new_run_id();
        let staging_dir = remote_compaction_staging_dir(&run_id);
        let outcomes = plan.groups.iter().map(|group| {
            execute_compaction_group_location(
                &CompactionGroupTask {
                    table_dir: plan.table_dir.clone(),
                    table_location: plan.table_location.clone(),
                    base_metadata_location: plan.base_metadata_location.clone(),
                    storage_credentials: Vec::new(),
                    base_snapshot_id: plan.base_snapshot_id,
                    group_id: group.group_id,
                    partition_spec_id: group.partition_spec_id,
                    input_file_paths: group.input_file_paths.clone(),
                    target_file_size_bytes: config.target_file_size_bytes,
                    sort_by: Vec::new(),
                    encoder: config.encoder.clone(),
                    staging_dir: staging_dir.clone(),
                    run_id: run_id.clone(),
                    worker_id: 0,
                },
                credentials,
            )
        });
        let committed =
            outcomes
                .collect::<Result<Vec<_>, _>>()
                .and_then(|outcomes| match &target {
                    Some(target) => {
                        commit_data_compaction_catalog(&plan, target, outcomes, credentials)
                    }
                    None => commit_data_compaction_location(&plan, outcomes, credentials),
                });
        goose_lakehouse::cleanup_staging_dir(&staging_dir);
        if committed.is_err() {
            cleanup_aborted_remote_compaction(
                location,
                plan.base_snapshot_id,
                &run_id,
                credentials,
            );
        }
        committed.map(|report| report.new_snapshot_id)
    }

    /// Removes orphans older than `age_ms`. The pass only reads until it knows what to delete,
    /// so a caller may repeat one that failed.
    pub fn remove_orphans(&self, age_ms: i64) -> Outcome<OrphanFilesReport> {
        let (location, credentials, age) = (&self.location, &self.credentials, Some(age_ms));
        let origin = &WriteOriginWire::Adhoc;
        let target = self.target().map_err(|error| error.code)?;
        match target {
            Some(target) => {
                remove_orphan_files_catalog(location, target, age, false, credentials, origin)
            }
            None => remove_orphan_files_location(location, age, false, credentials, origin),
        }
        .map_err(|error| error.code)
    }

    /// Location of the current metadata file.
    fn head(&self) -> String {
        match self.publication {
            Publication::Store => {
                let store = OpenDalObjectStore::from_uri(&self.location, self.credentials.clone());
                goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store(
                    &store.unwrap(),
                    &self.location,
                )
                .unwrap()
                .unwrap()
                .1
            }
            Publication::Pointer => {
                let loaded = self
                    .pointers()
                    .unwrap()
                    .load_table(&[NAMESPACE.into()], TABLE)
                    .unwrap_or_else(|error| {
                        panic!("seed {}: the table is unreadable: {error}", self.world.seed)
                    });
                loaded.unwrap().pointer.metadata_location
            }
            Publication::Rest => self.world.catalog.table(NAMESPACE, TABLE).unwrap().0,
        }
    }

    /// Reads the table and every file its history refers to.
    pub fn inspect(&self) -> Table {
        let object = |uri: &str| {
            let prefix = format!("s3://{BUCKET}/");
            uri.strip_prefix(&prefix).unwrap().to_owned()
        };
        let head = self.head();
        let store: Arc<dyn goose_io::ObjectStore> = Arc::new(
            OpenDalObjectStore::from_uri(&self.location, self.credentials.clone()).unwrap(),
        );
        let metadata = IcebergTableMetadata::load_from_store(&store, &head).unwrap();
        let mut reachable = BTreeSet::from([object(&head)]);
        for entry in metadata
            .extra
            .get("metadata-log")
            .into_iter()
            .flat_map(|log| {
                log.as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry["metadata-file"].as_str())
            })
        {
            reachable.insert(object(entry));
        }
        for snapshot in &metadata.snapshots {
            reachable.insert(object(&snapshot.manifest_list));
            for manifest in read_manifest_list_from_store(&store, &snapshot.manifest_list).unwrap()
            {
                reachable.insert(object(&manifest.manifest_path));
                for entry in read_manifest_file_from_store(&store, &manifest.manifest_path).unwrap()
                {
                    reachable.insert(object(&entry.data_file.file_path));
                }
            }
        }
        let source =
            IcebergTableSource::open_location(TABLE, &head, None, self.credentials.clone())
                .unwrap();
        let mut ids = Vec::new();
        for morsel in &source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap()
            .0
        {
            for batch in source.read_morsel(morsel, 1024).unwrap() {
                let batch = batch.compact();
                ids.extend(
                    (0..batch.num_rows).map(|row| match batch.column(0).get_scalar(row) {
                        ScalarValue::Int64(id) => id,
                        value => panic!("unexpected id {value:?}"),
                    }),
                );
            }
        }
        ids.sort_unstable();
        Table {
            metadata,
            reachable,
            ids,
        }
    }

    /// Checks that `table` holds the rows of every batch as often as its writer was told, and
    /// that its history is one chain of snapshots.
    pub fn check_history(&self, table: &Table, batches: &[(Vec<i64>, Outcome<i64>)]) {
        let seed = self.world.seed;
        let mut copies = BTreeMap::new();
        for id in &table.ids {
            *copies.entry(*id).or_insert(0) += 1;
        }
        for (writer, (ids, outcome)) in batches.iter().enumerate() {
            let found: BTreeSet<i32> = ids
                .iter()
                .map(|id| copies.remove(id).unwrap_or(0))
                .collect();
            let expected: &[i32] = match outcome {
                Ok(_) => &[1],
                Err(ErrorCode::CommitUnknown) => &[0, 1],
                Err(_) => &[0],
            };
            assert!(
                found.len() == 1 && found.iter().all(|count| expected.contains(count)),
                "seed {seed} {:?}: writer {writer} got {outcome:?}, but its rows appear {found:?} times\n{}",
                self.publication,
                self.history(),
            );
        }
        assert!(
            copies.is_empty(),
            "seed {seed}: rows nobody wrote: {copies:?}"
        );

        let mut parent = None;
        let mut sequence = 0;
        for snapshot in &table.metadata.snapshots {
            assert_eq!(
                snapshot.parent_snapshot_id, parent,
                "seed {seed}: broken chain"
            );
            assert_eq!(
                snapshot.sequence_number,
                sequence + 1,
                "seed {seed}: sequence gap"
            );
            parent = Some(snapshot.snapshot_id);
            sequence = snapshot.sequence_number;
        }
        assert_eq!(table.metadata.current_snapshot_id, parent, "seed {seed}");
        assert_eq!(
            table.metadata.last_sequence_number,
            i64::try_from(sequence).unwrap(),
            "seed {seed}"
        );
        for (_, outcome) in batches {
            if let Ok(id) = outcome {
                assert!(
                    table
                        .metadata
                        .snapshots
                        .iter()
                        .any(|s| s.snapshot_id == *id),
                    "seed {seed}: acknowledged snapshot {id} is not in the history"
                );
            }
        }
    }

    /// Objects in the table directory that no revision refers to.
    pub fn unreferenced(&self, table: &Table) -> Vec<String> {
        let mut keys = self.world.objects.keys_with_prefix(&self.key(""));
        keys.retain(|key| {
            // The catalog owns the metadata files of a REST table.
            let of_catalog = self.publication == Publication::Rest && key.ends_with(".json");
            !table.reachable.contains(key) && !of_catalog && !key.ends_with("version-hint.text")
        });
        keys
    }

    /// The admitted requests, for a failure report.
    pub fn history(&self) -> String {
        let steps = self.world.trace();
        let lines = steps.iter().map(|step| {
            let fault = step.fault.map_or(String::new(), |f| format!(" -> {f:?}"));
            format!(
                "  actor {} {:?} {}{fault}",
                step.actor, step.op, step.object
            )
        });
        lines.collect::<Vec<_>>().join("\n")
    }
}

/// One consistent reading of the table.
pub struct Table {
    pub metadata: IcebergTableMetadata,
    pub reachable: BTreeSet<String>,
    pub ids: Vec<i64>,
}
