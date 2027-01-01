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

//! Generic catalog tables: the pointer write is the only commit point of a sink, a purge deletes
//! only what the table owns, and a dropped local table stays dropped.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::credentials::StorageCredentials;
use goose_ir::CasGenericCatalogWrite;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_lakehouse::CommitOutcome;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::PurgeOutcome;
use goose_lakehouse::SinkCommitSummary;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::StorageLocation;
use goose_lakehouse::commit_sink;
use goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::sink::cleanup_aborted_remote_sink;
use goose_lakehouse::sink::staging_dir_for_location;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::remote_storage::mock_s3;
use crate::remote_storage::mock_s3::MockS3Server;

const BUCKET: &str = "generic-cas-bucket";
const POINTER: &str = "wh/_catalog/tables/ns/t.json";

fn schema() -> Schema {
    Schema::new(vec![Field::new("id", DataType::Int64, false)])
}

fn ns() -> Vec<String> {
    vec!["ns".to_owned()]
}

fn write_part(config: &SinkConfig, run: &str, id: i64) -> goose_lakehouse::DriverSinkOutcome {
    let schema = schema();
    let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(id)]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    let staging = staging_dir_for_location(&config.target_location(), run);
    let mut writer = DriverSinkWriter::new(config.clone(), schema, staging, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap()
}

struct Warehouse {
    catalog: S3CasCatalogAdapter,
    credentials: StorageCredentials,
}

impl Warehouse {
    fn open(uri: &str, credentials: StorageCredentials) -> Self {
        let catalog = S3CasCatalogAdapter::open(uri, credentials.clone()).unwrap();
        catalog.ensure_namespace_path(&ns()).unwrap();
        Self {
            catalog,
            credentials,
        }
    }

    fn pointer(&self) -> GenericTablePointer {
        self.catalog
            .load_generic_table(&ns(), "t")
            .unwrap()
            .unwrap()
            .pointer
    }

    fn config(&self, target: &str, mode: SinkWriteMode, cas: CasGenericCatalogWrite) -> SinkConfig {
        SinkConfig {
            format: SinkFormat::Csv,
            write_mode: mode,
            credentials: self.credentials.clone(),
            cas_generic_catalog: Some(cas),
            ..SinkConfig::new(PathBuf::from(target))
        }
    }

    fn create(&self, location: &str) -> SinkConfig {
        let bound = self
            .catalog
            .bind_generic_write(&ns(), "t", location, "csv", false)
            .unwrap();
        self.config(location, SinkWriteMode::ErrorIfExists, bound)
    }

    /// `CREATE OR REPLACE TABLE`, or `INSERT OVERWRITE` with `dml`.
    fn overwrite(&self, dml: bool) -> SinkConfig {
        let location = self.pointer().location;
        let mut bound = self
            .catalog
            .bind_generic_write(&ns(), "t", &location, "csv", true)
            .unwrap();
        bound.is_dml_write = dml;
        self.config(&location, SinkWriteMode::Overwrite, bound)
    }

    fn append(&self) -> SinkConfig {
        let config = self.overwrite(true);
        SinkConfig {
            write_mode: SinkWriteMode::Append,
            ..config
        }
    }

    fn run(&self, config: &SinkConfig, id: i64) -> exn::Result<SinkCommitSummary, IoError> {
        let run = goose_io::new_run_id();
        commit_sink(config, &schema(), vec![write_part(config, &run, id)])
    }

    /// Changes the pointer revision the way a concurrent `ALTER TABLE` does.
    fn touch(&self, value: &str) {
        self.catalog
            .update_generic_table_properties_with_origin(
                &ns(),
                "t",
                None,
                BTreeMap::from([("note".to_owned(), value.to_owned())]),
                &[],
                &WriteOriginWire::Adhoc,
            )
            .unwrap();
    }
}

/// Every file below `root` with its content.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            if entry.path().is_dir() {
                dirs.push(entry.path());
            } else {
                files.insert(entry.path(), std::fs::read(entry.path()).unwrap());
            }
        }
    }
    files
}

fn local_path(location: &str) -> PathBuf {
    goose_io::local_path_from_location(location).unwrap()
}

#[test]
fn local_overwrites_swap_versions_only_with_the_pointer() {
    for dml in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root_dir = std::fs::canonicalize(dir.path()).unwrap();
        let wh = Warehouse::open(root_dir.to_str().unwrap(), StorageCredentials::default());
        let tables = root_dir.join("ns");
        let root =
            S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
        wh.run(&wh.create(&root), 1).unwrap();
        wh.touch("kept");
        let created = wh.pointer();

        // A concurrent change of the pointer fails the commit and leaves the old version alone.
        let stale = wh.overwrite(dml);
        wh.touch("raced");
        let before = tree(&tables);
        let error = wh.run(&stale, 2).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(tree(&tables), before);

        // A foreign table in the directory fails the statement before the pointer moves.
        let log = local_path(&created.location).join("_delta_log");
        std::fs::create_dir(&log).unwrap();
        std::fs::write(log.join("0.json"), b"{}").unwrap();
        let before = tree(&tables);
        let error = wh.run(&wh.overwrite(dml), 2).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(tree(&tables), before);
        assert_eq!(wh.pointer().location, created.location);
        std::fs::remove_dir_all(&log).unwrap();

        // Each success moves the pointer to one new sibling and deletes the version before it.
        for id in 2..4 {
            let old = wh.pointer().location;
            let summary = wh.run(&wh.overwrite(dml), id).unwrap();
            let current = wh.pointer();
            assert_ne!(current.location, old);
            assert!(!local_path(&old).exists());
            assert_eq!(current.table_uuid, created.table_uuid);
            assert_eq!(current.properties["note"], "raced");
            assert_eq!(current.schema, created.schema);
            let name = current.location.rsplit('/').next().unwrap();
            assert_eq!(name.matches("-v-").count(), 1, "{name}");
            let files = tree(&tables);
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(
                files[&summary.output_files[0]],
                format!("id\n{id}\n").as_bytes()
            );
        }
        // The original LOCATION still names the table, and an empty result still has a file.
        let bound = wh
            .catalog
            .bind_generic_write(&ns(), "t", &root, "csv", true)
            .unwrap();
        let config = wh.config(&root, SinkWriteMode::Overwrite, bound);
        commit_sink(&config, &schema(), Vec::new()).unwrap();
        assert_eq!(tree(&tables).into_values().collect::<Vec<_>>(), [b"id\n"]);

        // An append that is overtaken by an overwrite leaves nothing behind.
        let append = wh.append();
        wh.run(&wh.overwrite(dml), 4).unwrap();
        let before = tree(&tables);
        let staged = write_part(&append, "append", 9);
        let error = commit_sink(&append, &schema(), vec![staged]).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(tree(&tables), before);
    }
}

#[test]
fn explicit_and_user_locations_stay_in_place_and_are_never_deleted_on_replace() {
    let dir = tempfile::tempdir().unwrap();
    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());
    let tables = dir.path().join("ns");
    let fixed_export = tables.join("fixed_export");
    let fixed_loc = fixed_export.to_string_lossy().into_owned();
    wh.run(&wh.create(&fixed_loc), 1).unwrap();
    let created_loc = wh.pointer().location;

    // A user-specified LOCATION inside the same namespace stays in place on INSERT OVERWRITE and
    // CREATE OR REPLACE instead of relocating into a `-v-<run_id>` sibling.
    for dml in [false, true] {
        wh.run(&wh.overwrite(dml), 2).unwrap();
        assert_eq!(wh.pointer().location, created_loc);
        assert!(fixed_export.exists());
        assert_eq!(
            tree(&tables).into_values().collect::<Vec<_>>(),
            [b"id\n2\n"]
        );
    }

    // Even a UUID-suffixed location created with `explicit_location = true` does NOT record
    // catalog-managed ownership: subsequent implicit INSERT OVERWRITE and cross-format CREATE OR
    // REPLACE must keep or leave the user's UUID-suffixed directory untouched.
    let explicit_uuid =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    wh.catalog
        .drop_generic_table_with_origin(&ns(), "t", false, &WriteOriginWire::Adhoc)
        .unwrap();
    let mut create_explicit = wh.create(&explicit_uuid);
    create_explicit.explicit_location = true;
    wh.run(&create_explicit, 3).unwrap();
    assert!(
        !wh.pointer()
            .properties
            .contains_key("goose.catalog.managed_location")
    );
    // ALTER TABLE cannot spoof or unset the reserved catalog ownership marker.
    assert_eq!(
        wh.catalog
            .update_generic_table_properties_with_origin(
                &ns(),
                "t",
                None,
                BTreeMap::from([("goose.catalog.managed_location".into(), "true".into())]),
                &[],
                &WriteOriginWire::Adhoc,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    // Implicit INSERT OVERWRITE (explicit_location = false) honors the absent pointer flag and
    // stays in place without relocating to `-v-<run_id>`.
    wh.run(&wh.overwrite(true), 30).unwrap();
    assert_eq!(
        StorageLocation::parse(&wh.pointer().location).unwrap(),
        StorageLocation::parse(&explicit_uuid).unwrap(),
    );
    // Cross-format CREATE OR REPLACE to a new catalog-owned directory leaves the user's explicit
    // UUID-suffixed directory intact.
    let next_owned_after_explicit =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    let bound = wh
        .catalog
        .bind_generic_write(&ns(), "t", &next_owned_after_explicit, "parquet", true)
        .unwrap();
    let mut replace_explicit_cfg =
        wh.config(&next_owned_after_explicit, SinkWriteMode::Overwrite, bound);
    replace_explicit_cfg.format = SinkFormat::Parquet;
    wh.run(&replace_explicit_cfg, 31).unwrap();
    assert!(wh.pointer().location.contains("-v-"));
    assert_eq!(
        wh.pointer()
            .properties
            .get("goose.catalog.managed_location")
            .map(String::as_str),
        Some("true")
    );
    assert!(local_path(&explicit_uuid).exists());
    // The prior user-chosen `fixed_export` directory inside the warehouse is untouched.
    assert_eq!(
        tree(&fixed_export).into_values().collect::<Vec<_>>(),
        [b"id\n2\n"]
    );

    // Cross-format CREATE OR REPLACE from a user-chosen warehouse LOCATION into a catalog-owned
    // location must never delete the user's previous directory (even when it contains foreign
    // files next to the data).
    let archive_dir = dir.path().join("archive/important_csv");
    std::fs::create_dir_all(&archive_dir).unwrap();
    std::fs::write(archive_dir.join("notes.txt"), b"keep me").unwrap();
    let archive_loc = archive_dir.to_string_lossy().into_owned();
    let archive_ptr =
        GenericTablePointer::with_generated_uuid("csv", &archive_loc, BTreeMap::new()).unwrap();
    wh.catalog
        .drop_generic_table_with_origin(&ns(), "t", false, &WriteOriginWire::Adhoc)
        .unwrap();
    wh.catalog
        .create_generic_table_with_origin(&ns(), "t", &archive_ptr, &WriteOriginWire::Adhoc)
        .unwrap();
    let new_owned =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    let bound = wh
        .catalog
        .bind_generic_write(&ns(), "t", &new_owned, "parquet", true)
        .unwrap();
    let mut replace_cfg = wh.config(&new_owned, SinkWriteMode::Overwrite, bound);
    replace_cfg.format = SinkFormat::Parquet;
    wh.run(&replace_cfg, 4).unwrap();
    assert!(wh.pointer().location.contains("-v-"));
    assert_eq!(
        std::fs::read(archive_dir.join("notes.txt")).unwrap(),
        b"keep me"
    );
}

#[cfg(unix)]
#[test]
fn local_versioned_overwrite_rejects_symlinked_namespace_even_from_external_old() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let external_old = outside.path().join("ext_table");
    std::fs::create_dir_all(&external_old).unwrap();
    std::fs::write(external_old.join("part-00000.csv"), b"id\n1\n").unwrap();

    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());
    let ptr = GenericTablePointer::with_generated_uuid(
        "csv",
        external_old.to_str().unwrap(),
        BTreeMap::new(),
    )
    .unwrap();
    wh.catalog
        .create_generic_table_with_origin(&ns(), "t", &ptr, &WriteOriginWire::Adhoc)
        .unwrap();

    // Bind cross-format replacement before the namespace directory becomes a symlink (TOCTOU).
    let next_owned =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    let bound = wh
        .catalog
        .bind_generic_write(&ns(), "t", &next_owned, "parquet", true)
        .unwrap();
    let mut cfg = wh.config(&next_owned, SinkWriteMode::Overwrite, bound);
    cfg.format = SinkFormat::Parquet;

    let symlink_target = outside.path().join("linked_ns");
    std::fs::create_dir_all(&symlink_target).unwrap();
    std::os::unix::fs::symlink(&symlink_target, dir.path().join("ns")).unwrap();

    let error = wh.run(&cfg, 2).unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied, "{error}");
    assert!(tree(&symlink_target).is_empty());
    assert!(external_old.join("part-00000.csv").exists());

    // A symlink inside the warehouse pointing directly back to the warehouse root must also be
    // rejected rather than returning early on canonical warehouse equality.
    std::fs::remove_file(dir.path().join("ns")).unwrap();
    std::os::unix::fs::symlink(dir.path(), dir.path().join("ns")).unwrap();
    let error = wh.run(&cfg, 3).unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied, "{error}");
}

#[test]
fn a_losing_create_removes_only_its_own_files() {
    let dir = tempfile::tempdir().unwrap();
    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());
    let root = dir.path().join("ns/shared");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("part-00000.csv"), b"id\n7\n").unwrap();
    let location = root.to_str().unwrap();
    let bind = || {
        let bound = wh
            .catalog
            .bind_generic_write(&ns(), "t", location, "csv", true)
            .unwrap();
        assert!(bound.base.is_none());
        wh.config(location, SinkWriteMode::Overwrite, bound)
    };

    // Another writer creates the table first.
    let config = bind();
    let before = tree(&root);
    let staged = write_part(&config, "loser", 1);
    let theirs =
        GenericTablePointer::with_generated_uuid("csv", location, BTreeMap::new()).unwrap();
    wh.catalog
        .create_generic_table_with_origin(&ns(), "t", &theirs, &WriteOriginWire::Adhoc)
        .unwrap();
    let error = commit_sink(&config, &schema(), vec![staged]).unwrap_err();
    assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
    assert_eq!(tree(&root), before);
    wh.catalog
        .drop_generic_table_with_origin(&ns(), "t", false, &WriteOriginWire::Adhoc)
        .unwrap();

    // When the pointer lock cannot even be opened, no pointer write is attempted, so the commit
    // is known not to have landed and only this run's staged file is cleaned up.
    let config = bind();
    let blocker = dir.path().join("_catalog/tables/ns/.t.json.lock");
    std::fs::create_dir_all(&blocker).unwrap();
    let run = goose_io::new_run_id();
    let staged = write_part(&config, &run, 3);
    let error = commit_sink(&config, &schema(), vec![staged]).unwrap_err();
    assert_ne!(error.code, ErrorCode::CommitUnknown, "{error}");
    assert_eq!(tree(&root), before);
    std::fs::remove_dir(&blocker).unwrap();

    // The winner replaces the files that were there.
    wh.run(&bind(), 2).unwrap();
    assert_eq!(tree(&root).into_values().collect::<Vec<_>>(), [b"id\n2\n"]);
}

async fn with_s3(test: impl FnOnce(Arc<MockS3Server>, Warehouse) + Send + 'static) {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let credentials = StorageCredentials::from_properties(
            format!("s3://{BUCKET}"),
            HashMap::from([
                ("s3.endpoint".into(), format!("http://{addr}")),
                ("s3.access-key-id".into(), "test-ak".into()),
                ("s3.secret-access-key".into(), "test-sk".into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap();
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host_guard = host.enter();
        let warehouse = Warehouse::open(&format!("s3://{BUCKET}/wh"), credentials);
        test(state, warehouse);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_overwrites_settle_every_pointer_outcome() {
    with_s3(|state, wh| {
        let runtime = tokio::runtime::Handle::current();
        let root =
            S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
        wh.run(&wh.create(&root), 1).unwrap();
        let data = || state.keys_with_prefix("wh/ns/");
        for dml in [false, true] {
            // Workers upload into the new version, never into the current one.
            let old = data();
            let config = wh.overwrite(dml);
            let run = goose_io::new_run_id();
            let staged = write_part(&config, &run, 2);
            let uri = staged.staged_files[0].remote_uri.clone().unwrap();
            assert!(uri.contains(&format!("-v-{run}/")), "{uri}");
            cleanup_aborted_remote_sink(&config, &run);
            assert_eq!(data(), old);

            // Rejected (412): rollback deletes only this run's verified files and preserves an
            // unrelated dataset file that arrived in `next` during CAS.
            let run = goose_io::new_run_id();
            let staged = write_part(&config, &run, 2);
            let uri = staged.staged_files[0].remote_uri.clone().unwrap();
            let next_rej = uri.rsplit_once('/').unwrap().0.to_owned();
            let rej_prefix = next_rej.strip_prefix(&format!("s3://{BUCKET}/")).unwrap();
            let bystander_key = format!("{rej_prefix}/part-other-run-w0-d0-00000.csv");
            let gate = state.pause_next("PUT", POINTER);
            *state.put_errors.lock() = vec![(POINTER, Some("412 Precondition Failed"))];
            let host = goose_ir::GlobalContext::entered();
            let error = std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let _host_guard = host.as_ref().map(|h| h.enter());
                    commit_sink(&config, &schema(), vec![staged])
                });
                runtime.block_on(gate.wait());
                state.insert(&bystander_key, b"id\n99\n".to_vec());
                gate.release.set();
                writer.join().unwrap().unwrap_err()
            });
            assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
            assert!(
                data().contains(&bystander_key),
                "rollback deleted unrelated file: {:?}",
                data()
            );
            assert!(
                !data().contains(
                    &uri.strip_prefix(&format!("s3://{BUCKET}/"))
                        .unwrap()
                        .to_owned()
                ),
                "rollback left rejected run output behind: {:?}",
                data()
            );
            state.objects.write().unwrap().remove(&bystander_key);
            assert_eq!(data(), old);

            // Unknown: both versions stay, and repeated abort sweeps stay idempotently protected.
            *state.put_errors.lock() = vec![(POINTER, Some("403 Forbidden"))];
            let run = goose_io::new_run_id();
            let staged = write_part(&config, &run, 3);
            let error = commit_sink(&config, &schema(), vec![staged]).unwrap_err();
            state.put_errors.lock().clear();
            assert_eq!(error.code, ErrorCode::CommitUnknown, "{error}");
            let kept = data();
            assert_eq!(kept.len(), old.len() + 1, "{kept:?}");
            cleanup_aborted_remote_sink(&config, &run);
            assert_eq!(data(), kept);
            cleanup_aborted_remote_sink(&config, &run);
            assert_eq!(data(), kept);
            // Clean up the synthetic uncertain object before the next subcase.
            let uncertain_key = kept.iter().find(|k| !old.contains(k)).unwrap().clone();
            state.objects.write().unwrap().remove(&uncertain_key);
            assert_eq!(data(), old);

            // Landed, then concurrently altered before settlement reads the pointer back:
            // settlement must never classify the live location as NotCommitted and delete it,
            // and repeated abort sweeps stay idempotently protected.
            let run = goose_io::new_run_id();
            let staged = write_part(&config, &run, 40);
            let uri = staged.staged_files[0].remote_uri.clone().unwrap();
            let next_live = uri.rsplit_once('/').unwrap().0.to_owned();
            let live_key = uri
                .strip_prefix(&format!("s3://{BUCKET}/"))
                .unwrap()
                .to_owned();
            let gate = state.pause_next("PUT", POINTER);
            let mut altered = wh.pointer();
            altered.location.clone_from(&next_live);
            altered
                .properties
                .insert("altered_by".to_owned(), format!("concurrent_alter_{dml}"));
            let host = goose_ir::GlobalContext::entered();
            let error = std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let _host_guard = host.as_ref().map(|h| h.enter());
                    commit_sink(&config, &schema(), vec![staged])
                });
                runtime.block_on(gate.wait());
                state.insert(POINTER, serde_json::to_vec(&altered).unwrap());
                gate.release.set();
                writer.join().unwrap().unwrap_err()
            });
            assert_eq!(error.code, ErrorCode::CommitUnknown, "{error}");
            assert!(
                data().contains(&live_key),
                "live version deleted on concurrent ALTER settlement: {:?}",
                data()
            );
            // Repeated abort sweeps respect the uncertain-run retention marker idempotently.
            cleanup_aborted_remote_sink(&config, &run);
            cleanup_aborted_remote_sink(&config, &run);
            assert!(data().contains(&live_key));

            // Re-bind after the concurrent ALTER so the next case settles a clean landed retry.
            let config = wh.overwrite(dml);
            // Landed: the first copy of the request took effect, and its repetition conflicts.
            // A stray object of a failed attempt does not become part of the table.
            let run = goose_io::new_run_id();
            let staged = write_part(&config, &run, 4);
            let uri = staged.staged_files[0].remote_uri.clone().unwrap();
            let next = uri.rsplit_once('/').unwrap().0.to_owned();
            let prefix = next.strip_prefix(&format!("s3://{BUCKET}/")).unwrap();
            state.insert(
                format!("{prefix}/part-{run}-w7-d0-00000.csv"),
                b"id\n0\n".to_vec(),
            );
            let gate = state.pause_next("PUT", POINTER);
            let mut pointer = wh.pointer();
            pointer.location.clone_from(&next);
            let host = goose_ir::GlobalContext::entered();
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let _host_guard = host.as_ref().map(|h| h.enter());
                    commit_sink(&config, &schema(), vec![staged])
                });
                runtime.block_on(gate.wait());
                state.insert(POINTER, serde_json::to_vec(&pointer).unwrap());
                gate.release.set();
                writer.join().unwrap().unwrap();
            });
            assert_eq!(wh.pointer().location, next);
            assert!(
                !data().contains(&live_key),
                "replaced catalog-owned version was not deleted: {:?}",
                data()
            );
            assert!(
                data().contains(
                    &uri.strip_prefix(&format!("s3://{BUCKET}/"))
                        .unwrap()
                        .to_owned()
                ),
                "{:?}",
                data()
            );
            assert!(
                !data().contains(&format!("{prefix}/part-{run}-w7-d0-00000.csv")),
                "stray part was not swept: {:?}",
                data()
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_creates_never_delete_a_winning_table() {
    with_s3(|state, wh| {
        let root = format!("s3://{BUCKET}/wh/ns/t");
        let pointer =
            GenericTablePointer::with_generated_uuid("csv", &root, BTreeMap::new()).unwrap();
        let config = wh.create(&root);
        // Another writer creates the table at the same location first.
        *state.cas_inject_once.write().unwrap() =
            Some((POINTER.to_owned(), serde_json::to_vec(&pointer).unwrap()));
        let run = goose_io::new_run_id();
        let staged = write_part(&config, &run, 1);
        let error = commit_sink(&config, &schema(), vec![staged]).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert!(state.keys_with_prefix("wh/ns/").is_empty());
        state.insert("wh/ns/t/theirs.csv", b"id\n5\n".to_vec());
        assert_eq!(wh.pointer().table_uuid, pointer.table_uuid);

        let outcome =
            wh.catalog
                .create_generic_table_outcome(&ns(), "t", &pointer, &WriteOriginWire::Adhoc);
        // The same table under the same UUID is this writer's own earlier request.
        assert!(
            matches!(outcome, CommitOutcome::Committed(_)),
            "{outcome:?}"
        );
        *state.put_errors.lock() = vec![("ns/u.json", Some("403 Forbidden"))];
        let lost =
            GenericTablePointer::with_generated_uuid("csv", format!("{root}2"), BTreeMap::new())
                .unwrap();
        let outcome =
            wh.catalog
                .create_generic_table_outcome(&ns(), "u", &lost, &WriteOriginWire::Adhoc);
        state.put_errors.lock().clear();
        assert!(matches!(outcome, CommitOutcome::Unknown(_)), "{outcome:?}");
        assert_eq!(state.keys_with_prefix("wh/ns/"), ["wh/ns/t/theirs.csv"]);
    })
    .await;
}

#[test]
fn purge_deletes_owned_files_or_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());
    let root = dir.path().join("ns/t");
    let config = wh.create(root.to_str().unwrap());
    wh.run(&config, 1).unwrap();
    std::fs::write(root.join("_SUCCESS"), b"").unwrap();
    let purge = || {
        wh.catalog
            .drop_generic_table_with_outcome(&ns(), "t", true, &WriteOriginWire::Adhoc)
    };
    for foreign in [
        "_delta_log/0.json",
        ".hoodie/hoodie.properties",
        "_spark_metadata/0",
        ".git/HEAD",
        "metadata/v1.metadata.json",
        "notes.txt",
        "id=1$folder$",
    ] {
        let path = root.join(foreign);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"content").unwrap();
        let before = tree(dir.path());
        let error = purge().unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{foreign}: {error}");
        let mut after = tree(dir.path());
        after.retain(|file, _| before.contains_key(file));
        assert_eq!(after, before, "{foreign}");
        assert_eq!(wh.pointer().format, "csv");
        std::fs::remove_file(&path).unwrap();
        if path.parent() != Some(root.as_path()) {
            std::fs::remove_dir(path.parent().unwrap()).unwrap();
        }
    }
    assert_eq!(purge().unwrap(), PurgeOutcome::Purged { files_deleted: 2 });
    assert!(!root.exists());
    assert!(!wh.catalog.table_exists(&ns(), "t").unwrap());
    assert!(purge().is_err());
}

#[test]
fn a_dropped_local_table_stays_dropped_without_its_lock() {
    let dir = tempfile::tempdir().unwrap();
    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());
    let location = format!("{}/ns/t", wh.catalog.warehouse());
    let metadata = goose_iceberg_spec::TableMetadata::new(
        2,
        "11111111-1111-4111-8111-111111111111",
        &location,
        1_700_000_000_000,
        &[goose_iceberg_spec::Field::new(1, "id", "long", true)],
    )
    .unwrap();
    let entries = dir.path().join("_catalog/tables/ns");
    let tombstone = entries.join(".t.tombstone");
    let locks = || {
        std::fs::read_dir(&entries)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".lock"))
            .count()
    };
    let legacy = dir.path().join("ns/t/metadata/v1.metadata.json");
    std::fs::create_dir_all(legacy.parent().unwrap()).unwrap();
    std::fs::write(&legacy, serde_json::to_vec(metadata.json()).unwrap()).unwrap();
    let discover = || wh.catalog.discover(&ns(), "t").unwrap();
    // A pre-tombstone legacy lock suppresses rediscovery of an unregistered local table directory;
    // once removed, the unregistered directory is discoverable again until dropped with a
    // tombstone.
    std::fs::create_dir_all(&entries).unwrap();
    let legacy_lock = entries.join(".t.json.lock");
    std::fs::write(&legacy_lock, b"").unwrap();
    assert_eq!(discover(), None);
    std::fs::remove_file(&legacy_lock).unwrap();
    assert!(discover().is_some());

    wh.catalog.register_table(&ns(), "t", &location).unwrap();
    wh.catalog.drop_table(&ns(), "t", false).unwrap();
    assert_eq!(locks(), 0);
    assert!(tombstone.exists());
    assert_eq!(discover(), None);

    wh.catalog.register_table(&ns(), "t", &location).unwrap();
    assert!(!tombstone.exists());
    wh.catalog
        .rename_table(&ns(), "t", &ns(), "renamed")
        .unwrap();
    assert!(tombstone.exists());
    assert_eq!(discover(), None);
    wh.catalog
        .rename_table(&ns(), "renamed", &ns(), "t")
        .unwrap();
    assert!(!tombstone.exists());

    std::fs::write(dir.path().join("ns/t/.v1.metadata.json.lock"), b"").unwrap();
    wh.catalog.drop_table(&ns(), "t", true).unwrap();
    assert!(!dir.path().join("ns/t").exists());
    assert!(!tombstone.exists());
    assert_eq!(locks(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3a_spellings_name_the_same_table() {
    let canonical = StorageLocation::parse(&format!("s3://{BUCKET}/wh/ns/t")).unwrap();
    for spelling in ["s3a", "s3n", "S3"] {
        let other = StorageLocation::parse(&format!("{spelling}://{BUCKET}/wh/ns/t/")).unwrap();
        assert_eq!(other, canonical);
        assert!(other.is_remote());
    }
    let warehouse = StorageLocation::parse_s3_warehouse(&format!("s3a://{BUCKET}/wh")).unwrap();
    assert!(canonical.is_child_of(&warehouse));
    assert!(!warehouse.is_child_of(&warehouse));
    let sibling = StorageLocation::parse(&format!("s3://{BUCKET}/wh2/ns/t")).unwrap();
    assert!(!sibling.is_child_of(&warehouse));
    assert!(StorageLocation::parse_s3_warehouse("https://example.com/wh").is_err());
    let dir = tempfile::tempdir().unwrap();
    let local = StorageLocation::parse(dir.path().to_str().unwrap()).unwrap();
    assert_eq!(StorageLocation::parse(&format!("{local}/")).unwrap(), local);
    assert!(!local.is_remote() && local.as_str().starts_with("file://"));

    with_s3(|state, wh| {
        // Another engine registered its table under an s3a:// location.
        let location = format!("s3a://{BUCKET}/wh/ns/ice");
        let metadata = goose_iceberg_spec::TableMetadata::new(
            2,
            "11111111-1111-4111-8111-111111111111",
            &location,
            1_700_000_000_000,
            &[goose_iceberg_spec::Field::new(1, "id", "long", true)],
        )
        .unwrap();
        state.insert(
            "wh/ns/ice/metadata/v1.metadata.json",
            serde_json::to_vec(metadata.json()).unwrap(),
        );
        wh.catalog.register_table(&ns(), "ice", &location).unwrap();
        for (id, target) in [(1, &location), (2, &location.replace("s3a:", "s3:"))] {
            let staging = tempfile::tempdir().unwrap();
            let staged_path = staging.path().join(format!("{id}.parquet"));
            let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(id)]).unwrap();
            let batch = RowVector::new(Arc::new(schema()), vec![column]).unwrap();
            goose_io::write_parquet_file_with_field_ids(&staged_path, &schema(), &[1], &[batch], 8)
                .unwrap();
            let bound = wh.catalog.bind_write(&ns(), "ice", target, true).unwrap();
            goose_lakehouse::IcebergTableWriter::commit_parquet_files_location_with_options(
                target,
                &schema(),
                &[],
                &[goose_lakehouse::iceberg::writer::IcebergStagedFile {
                    bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
                    staged_path,
                    relative_name: format!("{id}.parquet"),
                    partition_values: HashMap::new(),
                    rows_written: 1,
                    remote_uri: None,
                    precomputed_stats: None,
                }],
                SinkWriteMode::Append,
                &goose_ir::SinkOptions {
                    iceberg_catalog: Some(Box::new(bound)),
                    ..Default::default()
                },
                &wh.credentials,
            )
            .unwrap();
        }
        let table = wh.catalog.load_table(&ns(), "ice").unwrap().unwrap();
        assert_eq!(table.metadata.snapshots().len(), 2);
        state.insert("wh/ns/ice2/data.parquet", b"other".to_vec());
        wh.catalog.drop_table(&ns(), "ice", true).unwrap();
        assert_eq!(
            state.keys_with_prefix("wh/ns/ice"),
            ["wh/ns/ice2/data.parquet"]
        );

        // A purge refuses the warehouse itself in every spelling.
        let mut root = metadata.json().clone();
        root["location"] = format!("s3a://{BUCKET}/wh").into();
        state.insert(
            "wh/metadata/v1.metadata.json",
            serde_json::to_vec(&root).unwrap(),
        );
        let pointer = serde_json::json!({
            "format_version": 1,
            "table_uuid": root["table-uuid"],
            "metadata_version": 1,
            "metadata_location": format!("s3://{BUCKET}/wh/metadata/v1.metadata.json"),
        });
        state.insert(
            "wh/_catalog/tables/ns/root.json",
            serde_json::to_vec(&pointer).unwrap(),
        );
        let before = state.keys_with_prefix("wh/");
        let error = wh.catalog.drop_table(&ns(), "root", true).unwrap_err();
        assert_eq!(error.code, ErrorCode::AccessDenied, "{error}");
        assert_eq!(state.keys_with_prefix("wh/"), before);
        let mut objects = state.objects.write().unwrap();
        objects.remove("wh/metadata/v1.metadata.json");
        objects.remove("wh/_catalog/tables/ns/root.json");
        drop(objects);

        // The first append to a location outside any catalog finds no layout to follow.
        let plain = SinkConfig {
            format: SinkFormat::Csv,
            write_mode: SinkWriteMode::Append,
            credentials: wh.credentials.clone(),
            ..SinkConfig::new(PathBuf::from(format!("s3a://{BUCKET}/plain")))
        };
        for files in 1..3 {
            wh.run(&plain, 1).unwrap();
            assert_eq!(state.keys_with_prefix("plain/").len(), files);
        }

        // A generic pointer written with s3a:// binds, appends and overwrites as well.
        let s3_root =
            S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
        let root_prefix = s3_root
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        let root = s3_root.replacen("s3://", "s3a://", 1);
        let pointer = GenericTablePointer::with_generated_uuid(
            "csv",
            &root,
            BTreeMap::from([(
                "goose.catalog.managed_location".to_owned(),
                "true".to_owned(),
            )]),
        )
        .unwrap();
        state.insert(format!("{root_prefix}/part-00000.csv"), b"id\n1\n".to_vec());
        wh.catalog
            .create_generic_table_with_origin(&ns(), "t", &pointer, &WriteOriginWire::Adhoc)
            .unwrap();
        wh.run(&wh.append(), 2).unwrap();
        assert_eq!(state.keys_with_prefix(&format!("{root_prefix}/")).len(), 2);
        // Rows of another type do not reach the table.
        let config = wh.append();
        let run = goose_io::new_run_id();
        let staged = write_part(&config, &run, 5);
        let text = Schema::new(vec![Field::new("id", DataType::Utf8, false)]);
        let error = commit_sink(&config, &text, vec![staged]).unwrap_err();
        assert_eq!(error.code, ErrorCode::TypeMismatch, "{error}");
        assert_eq!(state.keys_with_prefix(&format!("{root_prefix}/")).len(), 2);
        wh.run(&wh.overwrite(true), 3).unwrap();
        assert!(
            state
                .keys_with_prefix(&format!("{root_prefix}/"))
                .is_empty()
        );
        assert_eq!(
            state.keys_with_prefix(&format!("{root_prefix}-v-")).len(),
            1
        );
    })
    .await;
}

#[test]
fn implicit_replace_preserves_unmanaged_ownership_and_shared_register_blocks_old_delete() {
    let dir = tempfile::tempdir().unwrap();
    let wh = Warehouse::open(dir.path().to_str().unwrap(), StorageCredentials::default());

    // 1. An explicit LOCATION whose path happens to carry a UUID v4 suffix stays unmarked even
    // after a subsequent implicit same-format CREATE OR REPLACE.
    let explicit_uuid =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    let mut create_explicit = wh.create(&explicit_uuid);
    create_explicit.explicit_location = true;
    wh.run(&create_explicit, 1).unwrap();
    assert!(
        !wh.pointer()
            .properties
            .contains_key("goose.catalog.managed_location")
    );

    let implicit_replace = wh.overwrite(false);
    assert!(!implicit_replace.explicit_location);
    wh.run(&implicit_replace, 2).unwrap();
    assert_eq!(wh.pointer().location, explicit_uuid);
    assert!(
        !wh.pointer()
            .properties
            .contains_key("goose.catalog.managed_location"),
        "implicit same-format replace must not promote an unmanaged UUID directory"
    );

    // 2. A catalog-managed table whose current directory is also referenced by a registered
    // sibling table must not delete that shared directory when the original table advances.
    wh.catalog
        .drop_generic_table_with_origin(&ns(), "t", false, &WriteOriginWire::Adhoc)
        .unwrap();
    let managed =
        S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
    wh.run(&wh.create(&managed), 10).unwrap();
    assert_eq!(
        wh.pointer()
            .properties
            .get("goose.catalog.managed_location")
            .map(String::as_str),
        Some("true")
    );
    let shared_alias =
        GenericTablePointer::with_generated_uuid("csv", &managed, BTreeMap::new()).unwrap();
    wh.catalog
        .create_generic_table_with_origin(&ns(), "alias", &shared_alias, &WriteOriginWire::Adhoc)
        .unwrap();

    wh.run(&wh.overwrite(true), 20).unwrap();
    let v2 = wh.pointer().location;
    assert_ne!(v2, managed);
    assert!(
        !tree(&local_path(&managed)).is_empty(),
        "shared directory referenced by registered alias must not be deleted"
    );
    assert!(!tree(&local_path(&v2)).is_empty());

    // Once no sibling table references `v2`, advancing to `v3` deletes `v2` cleanly.
    wh.run(&wh.overwrite(true), 30).unwrap();
    let v3 = wh.pointer().location;
    assert_ne!(v3, v2);
    assert!(!local_path(&v2).exists());
    assert!(!tree(&local_path(&managed)).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_in_place_rename_retains_outputs_and_remove_strays_guards_completeness() {
    with_s3(|state, wh| {
        // Subcase A: remote in-place DML overwrite + concurrent RENAME TABLE -> CasConflict,
        // and subsequent remote abort sweeps must retain the newly published overwrite files.
        let explicit = format!("s3://{BUCKET}/wh/ns/explicit");
        let mut create = wh.create(&explicit);
        create.explicit_location = true;
        wh.run(&create, 1).unwrap();
        let before_keys = state.keys_with_prefix("wh/ns/explicit/");
        assert_eq!(before_keys.len(), 1);

        let overwrite = wh.overwrite(true);
        let run = goose_io::new_run_id();
        let staged = write_part(&overwrite, &run, 2);
        let uploaded_key = staged.staged_files[0]
            .remote_uri
            .as_ref()
            .unwrap()
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        // Simulate concurrent RENAME TABLE ns.t TO ns.renamed after binding (using the same
        // data directory) right as `commit_sink` publishes in place and re-checks the pointer.
        let gate = state.pause_next("DELETE", &before_keys[0]);
        let renamed_ptr = wh.pointer();
        let host = goose_ir::GlobalContext::entered();
        let error = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let _host_guard = host.as_ref().map(|h| h.enter());
                commit_sink(&overwrite, &schema(), vec![staged])
            });
            tokio::runtime::Handle::current().block_on(gate.wait());
            wh.catalog
                .create_generic_table_with_origin(
                    &ns(),
                    "renamed",
                    &renamed_ptr,
                    &WriteOriginWire::Adhoc,
                )
                .unwrap();
            wh.catalog
                .drop_generic_table_with_origin(&ns(), "t", false, &WriteOriginWire::Adhoc)
                .unwrap();
            gate.release.set();
            writer.join().unwrap().unwrap_err()
        });
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(
            state.keys_with_prefix("wh/ns/explicit/"),
            vec![uploaded_key.clone()]
        );
        // Executor abort cleanup (even repeated) must not sweep the newly published overwrite.
        cleanup_aborted_remote_sink(&overwrite, &run);
        cleanup_aborted_remote_sink(&overwrite, &run);
        assert_eq!(
            state.keys_with_prefix("wh/ns/explicit/"),
            vec![uploaded_key]
        );

        // Subcase B: managed remote overwrite fails closed before CAS when an expected output
        // object is missing, keeping the old pointer and old files intact.
        let managed =
            S3CasCatalogAdapter::default_location(wh.catalog.warehouse(), &ns(), "t").unwrap();
        wh.run(&wh.create(&managed), 10).unwrap();
        let old_prefix = managed
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        let old_keys = state.keys_with_prefix(&format!("{old_prefix}/"));
        assert_eq!(old_keys.len(), 1);

        let overwrite = wh.overwrite(true);
        let run = goose_io::new_run_id();
        let staged = write_part(&overwrite, &run, 20);
        let missing_key = staged.staged_files[0]
            .remote_uri
            .as_ref()
            .unwrap()
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        state.objects.write().unwrap().remove(&missing_key);
        let error = commit_sink(&overwrite, &schema(), vec![staged]).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(wh.pointer().location, managed);
        assert_eq!(state.keys_with_prefix(&format!("{old_prefix}/")), old_keys);

        // Subcase C: an empty remote versioned overwrite whose `remove_strays` fails on a
        // foreign bystander still rolls back its newly written empty part file via the retained
        // publication summary, leaving only the foreign file in `next` and preserving `old`.
        let overwrite = wh.overwrite(true);
        let run = goose_io::new_run_id();
        let next_prefix = format!("{old_prefix}-v-{run}");
        let bystander = format!("{next_prefix}/part-foreign-w0-d0-00000.csv");
        state.insert(&bystander, b"id\n99\n".to_vec());
        let staging = staging_dir_for_location(&overwrite.target_location(), &run);
        let empty_outcome = DriverSinkWriter::new(overwrite.clone(), schema(), staging, 0, 0)
            .unwrap()
            .finish()
            .unwrap();
        let error = commit_sink(&overwrite, &schema(), vec![empty_outcome]).unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict, "{error}");
        assert_eq!(wh.pointer().location, managed);
        assert_eq!(state.keys_with_prefix(&format!("{old_prefix}/")), old_keys);
        assert_eq!(
            state.keys_with_prefix(&format!("{next_prefix}/")),
            vec![bystander],
            "empty overwrite rollback must delete its own empty output and keep foreign objects"
        );
    })
    .await;
}
