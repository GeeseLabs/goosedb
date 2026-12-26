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

use std::sync::Arc;

use fastant::Instant;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_ir::ErrorCode;

#[test]
fn native_registration_controls_both_sides_of_a_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control.reload_workspace(dir.path().to_str(), None).unwrap();
    let control = control.session_overlay();
    for (name, id) in [("customers", 42), ("orders", 17)] {
        let file_path = dir.path().join(format!("{name}.goose"));
        control
            .execute_sql(
                &format!(
                    "COPY (SELECT {id} AS id) TO '{}' (FORMAT GOOSE)",
                    file_path.display()
                ),
                None,
            )
            .unwrap();
    }
    let orders_path = dir.path().join("orders.goose");
    control
        .catalog
        .with_session_mut_for_test(|session| session.register_goose("customers", &orders_path))
        .unwrap();
    control
        .execute_sql(
            &format!(
                "COPY (SELECT id + 1 AS id FROM customers) TO '{}' (FORMAT GOOSE, OVERWRITE TRUE)",
                orders_path.display()
            ),
            None,
        )
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT id FROM orders", Some(1))
            .unwrap()
            .rows[0][0],
        serde_json::json!(18)
    );
}

#[test]
fn direct_sql_charges_the_callers_scan_budget() {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    let file = std::env::temp_dir().join(format!("{}.csv", goose_io::new_run_id()));
    std::fs::write(&file, "v\n1\n2\n3\n").unwrap();
    let sql = format!("SELECT SUM(v) FROM read_csv('{}')", file.display());
    for max in [65536, 1] {
        let limit = goose_vector::ScanByteBudget::new(Some(max));
        let _scope = limit.enter();
        let result = control.execute_sql(&sql, None);
        if max == 1 {
            assert!(result.unwrap_err().message.contains("max_scan_bytes"));
        } else {
            result.unwrap();
            assert!(limit.remaining().unwrap() < max);
        }
    }
    std::fs::remove_file(file).unwrap();
}

#[test]
fn cancelled_ctas_waiting_for_a_reader_leaves_no_output() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        ..Default::default()
    });
    let target = std::env::temp_dir().join(goose_io::new_run_id());
    let sql = format!(
        "CREATE TABLE output USING ICEBERG LOCATION '{}' AS SELECT 1 AS v",
        target.display()
    );
    let cancel = Arc::new(AtomicBool::new(false));
    let reader = control.lock_catalog_update_read_for_test();
    std::thread::scope(|threads| {
        let creator = threads.spawn(|| control.execute_sql_with_cancel(&sql, None, cancel.clone()));
        // A fair reader cannot enter once the publisher is queued behind our snapshot.
        let start = Instant::now();
        let queued = loop {
            if control.is_catalog_update_locked_for_test() {
                break true;
            }
            if start.elapsed() >= Duration::from_secs(10) {
                break false;
            }
            std::thread::yield_now();
        };
        cancel.store(true, Ordering::Release);
        drop(reader);
        assert_eq!(
            creator.join().unwrap().unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert!(queued);
    });
    assert!(control.catalog.get_table("output").is_none());
    assert!(!target.exists());
}

#[test]
fn sample_load_commit_and_deadline_cover_skipped_tables() {
    const LOAD: &str = "CALL load_sample('tpch', table = 'region', if_not_exists = true)";
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "sql".into(),
        ..Default::default()
    });
    let loaded = control.execute_sql(LOAD, None).unwrap();
    assert!(loaded.committed_for_test());

    let skipped = control.execute_sql(LOAD, Some(1)).unwrap();
    assert!(!skipped.committed_for_test());
    assert_eq!(skipped.rows[0][4], serde_json::json!("skipped"));

    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let error = control.execute_sql(LOAD, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::Timeout);
}
