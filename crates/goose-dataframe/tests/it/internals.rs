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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use goose_exec::ExecutionProfile;
use goose_ir::ScalarValue;
use goose_lakehouse::workspace::TableFormatSpec;

use crate::prelude::*;

#[test]
fn explicit_parquet_readers_preserve_worker_configuration_with_and_without_hive() {
    let dir = tempfile::tempdir().unwrap();
    let partition = dir.path().join("part=7");
    std::fs::create_dir(&partition).unwrap();
    let mut session = SessionContext::new();
    let SqlOutput::Rows {
        schema, batches, ..
    } = session.execute_etl_sql("SELECT 42 AS id").unwrap()
    else {
        panic!("expected rows")
    };
    goose_io::write_parquet_file(&partition.join("data.parquet"), &schema, &batches, 1).unwrap();
    let locations = [dir.path().display().to_string()];
    let grants = vec![goose_io::WireGrantEntry::new(
        locations[0].clone(),
        vec![("client.region".into(), "test".into())],
        None,
    )];
    let credentials = StorageCredentials::from_wire_entries(grants.clone()).unwrap();
    for hive_partitioning in [true, false] {
        let local = session
            .external_source_for_test(
                "events",
                &TableFormatSpec::Parquet { hive_partitioning },
                &locations,
                credentials.clone(),
            )
            .unwrap();
        assert_eq!(local.storage_credentials_wire(), grants);
        assert_eq!(
            local.schema().fields().iter().any(|f| f.name == "part"),
            hive_partitioning
        );
        let payload = local.encode_stage_source(&[]).unwrap().unwrap();
        let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
            "events",
            local.schema(),
            &payload,
            local.storage_credentials_wire(),
        )
        .unwrap();
        assert_eq!(worker.storage_credentials_wire(), grants);
        assert_eq!(worker.schema(), local.schema());
        for reader in [local, worker] {
            session.register_table("events", reader);
            let SqlOutput::Rows { batches, .. } =
                session.execute_etl_sql("SELECT id FROM events").unwrap()
            else {
                panic!("expected rows")
            };
            assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(42)]);
        }
    }
}

#[test]
fn partition_flags_use_exact_column_names() {
    let schema = Schema::new(vec![
        goose_ir::Field::new("Part", goose_ir::DataType::Int64, false),
        goose_ir::Field::new("part", goose_ir::DataType::Int64, false),
    ]);
    let (batches, _) =
        goose_session::context::describe_fields_batch_for_test(&schema, &["Part".to_owned()])
            .unwrap();
    let flags = &batches[0].columns[3];
    assert_eq!(flags.get_scalar(0), ScalarValue::Boolean(true));
    assert_eq!(flags.get_scalar(1), ScalarValue::Boolean(false));
}

#[test]
fn ndjson_scan_uri_supports_filename_and_error_options() {
    let path = std::env::temp_dir().join(format!("{}.ndjson", goose_io::new_run_id()));
    std::fs::write(&path, b"{\"value\":7}\ninvalid\n").unwrap();
    let location = path.to_str().unwrap();
    let options = BTreeMap::from([
        ("filename".into(), "true".into()),
        ("ignore_errors".into(), "true".into()),
    ]);
    let uri = goose_session::context::scan_uri_key_for_test("ndjson", location, &options).unwrap();
    let mut session = SessionContext::new();
    let SqlOutput::Rows { batches, .. } = session
        .execute_etl_sql(&format!("SELECT * FROM '{uri}'"))
        .unwrap()
    else {
        panic!("expected rows");
    };
    assert_eq!(batches.iter().map(|batch| batch.num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches[0].get_row(0),
        [
            goose_ir::ScalarValue::Int64(7),
            goose_ir::ScalarValue::Utf8(location.to_owned())
        ]
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn bare_names_do_not_probe_the_current_directory() {
    let existing = "Cargo.toml";
    assert!(std::path::Path::new(existing).is_file());
    for session in [
        SessionContext::new(),
        SessionContext::new().with_location_policy(goose_io::LocationPolicy::confined(Vec::new())),
    ] {
        for name in [existing, "events", "missing-fixture-name"] {
            assert!(
                session
                    .inspect_adhoc_location_for_test(name)
                    .unwrap()
                    .is_none(),
                "{name}"
            );
        }
        assert!(
            session
                .inspect_adhoc_location_for_test("./Cargo.toml")
                .is_err()
        );
    }
}

#[test]
fn compacted_storage_history_invalidates_lagging_private_mounts() {
    let mut shared = SessionContext::new();
    let mut local = shared.fork();
    local.register_memory("private", Schema::empty(), vec![]);
    local.mark_mounted_sink_for_test("private", "files");
    local.register_memory("independent", Schema::empty(), vec![]);
    let (len, max_len, floor) = shared.record_compacted_storage_revisions_for_test();
    assert!(len <= max_len);
    assert!(floor > local.storage_revision_for_test());
    local.refresh_shared_catalog_for_test(&shared);
    assert!(!local.catalog().contains_key("private"));
    assert!(local.catalog().contains_key("independent"));
    assert_eq!(
        local.storage_revision_for_test(),
        shared.storage_revision_for_test()
    );
}

#[test]
fn refreshing_an_unchanged_catalog_keeps_local_shadows_and_reveals_removed_shadows() {
    let mut baseline = SessionContext::new();
    baseline.register_memory("t", Schema::empty(), vec![]);
    let mut local = baseline.fork();
    let before = local.catalog_revision_for_test();
    local.refresh_shared_catalog_for_test(&baseline);
    assert_eq!(local.catalog_revision_for_test(), before);
    local.register_memory("t", Schema::empty(), vec![]);
    let private = Arc::clone(&local.catalog()["t"]);
    baseline.register_memory("t", Schema::empty(), vec![]);
    local.refresh_shared_catalog_for_test(&baseline);
    assert!(Arc::ptr_eq(&private, &local.catalog()["t"]));
    local.unregister_table("t");
    local.refresh_shared_catalog_for_test(&baseline);
    assert!(Arc::ptr_eq(&baseline.catalog()["t"], &local.catalog()["t"]));
    baseline.unregister_table("t");
    local.refresh_shared_catalog_for_test(&baseline);
    assert!(!local.catalog().contains_key("t"));
}

#[test]
fn releases_blocked_root_on_drop_and_preserves_terminal_profile() {
    for consume_all in [false, true] {
        let cancelled = Arc::new(AtomicBool::new(false));
        let schema = Arc::new(Schema::new(Vec::new()));
        let (started, receiving) = mpsc::channel();
        let mut stream = RecordBatchStream::distributed_for_test(
            schema.as_ref().clone(),
            cancelled.clone(),
            goose_vector::QueryDeadline::default(),
            move |output| {
                output(RowVector::empty(schema.clone())).map_err(DataFrameError::from_exec)?;
                started.send(()).unwrap();
                output(RowVector::empty(schema)).map_err(DataFrameError::from_exec)?;
                Ok(ExecutionProfile::default())
            },
        )
        .unwrap();
        assert!(stream.next().unwrap().is_ok());
        receiving.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(stream.profile().is_none());
        if consume_all {
            assert!(stream.next().unwrap().is_ok());
            assert!(stream.next().is_none());
            assert!(stream.profile().is_some());
        }
        drop(stream);
        assert_eq!(cancelled.load(Ordering::Acquire), !consume_all);
    }
}
