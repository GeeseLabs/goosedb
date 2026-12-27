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
                    "COPY (SELECT {id} AS id) TO '{}' WITH (FORMAT GOOSE)",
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
                "COPY (SELECT id + 1 AS id FROM customers) TO '{}' WITH (FORMAT GOOSE, OVERWRITE TRUE)",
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

#[test]
fn result_cache_scopes_caller_tokens_limits_and_bypasses_delegated_mounts() {
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: goose_control::ResultCacheConfig::enabled(),
        ..Default::default()
    });

    // (a) Distinct OBO JWTs sharing identical (tenant, subject, roles, scopes) must not share
    // entries.
    let caller_a =
        goose_io::test_utils::auth::caller_identity("ann", "obo-jwt-token-alpha", 4_000_000_000);
    let caller_b =
        goose_io::test_utils::auth::caller_identity("ann", "obo-jwt-token-beta", 4_000_000_000);
    let caller_a_exp =
        goose_io::test_utils::auth::caller_identity("ann", "obo-jwt-token-alpha", 4_000_000_060);
    assert_eq!(format!("{caller_a:?}"), "CallerIdentity([redacted])");

    let mut session_a = control.session_overlay();
    session_a.set_caller_for_test(Some(caller_a));
    let mut session_b = control.session_overlay();
    session_b.set_caller_for_test(Some(caller_b));
    let mut session_a_exp = control.session_overlay();
    session_a_exp.set_caller_for_test(Some(caller_a_exp));

    assert!(
        !session_a
            .execute_sql("SELECT 1 AS v", None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        session_a
            .execute_sql("SELECT 1 AS v", None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        !session_b
            .execute_sql("SELECT 1 AS v", None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        session_b
            .execute_sql("SELECT 1 AS v", None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        !session_a_exp
            .execute_sql("SELECT 1 AS v", None)
            .unwrap()
            .result_cache_hit
    );

    // (b) Tightening max_recursion_iterations or memory_limit_bytes must miss looser cached
    // entries.
    let recursive_sql = "WITH RECURSIVE cnt(n) AS (\
        SELECT 1 UNION ALL SELECT n + 1 FROM cnt WHERE n < 10\
    ) SELECT COUNT(*) AS c FROM cnt";
    let loose_rec = control.session_overlay();
    let first = loose_rec.execute_sql(recursive_sql, Some(10)).unwrap();
    assert!(!first.result_cache_hit);
    assert_eq!(first.rows, vec![vec![serde_json::json!(10)]]);
    assert!(
        loose_rec
            .execute_sql(recursive_sql, Some(10))
            .unwrap()
            .result_cache_hit
    );

    let tight_rec = control.session_overlay();
    tight_rec
        .catalog
        .with_session_mut_for_test(|s| s.set_max_recursion_depth(3));
    assert!(
        tight_rec.execute_sql(recursive_sql, None).is_err(),
        "tighter max_recursion_iterations must miss the looser cached result and fail"
    );

    let mem_sql = "SELECT SUM(v) AS s FROM (VALUES (1), (2), (3)) AS t(v)";
    let loose_mem = control.session_overlay();
    assert!(
        !loose_mem
            .execute_sql(mem_sql, None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        loose_mem
            .execute_sql(mem_sql, None)
            .unwrap()
            .result_cache_hit
    );

    let tight_mem = control.session_overlay();
    tight_mem
        .catalog
        .with_session_mut_for_test(|s| s.clamp_memory_limit(1024 * 1024));
    assert!(
        !tight_mem
            .execute_sql(mem_sql, None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        tight_mem
            .execute_sql(mem_sql, None)
            .unwrap()
            .result_cache_hit
    );

    let tighter_mem = control.session_overlay();
    tighter_mem
        .catalog
        .with_session_mut_for_test(|s| s.clamp_memory_limit(512 * 1024));
    assert!(
        !tighter_mem
            .execute_sql(mem_sql, None)
            .unwrap()
            .result_cache_hit
    );

    // (c) Delegated/passthrough mounts must bypass the result cache completely.
    let spec = crate::common::workspace(
        r#"
[auth.obo]
type = "passthrough"
token_exchange_uri = "https://exchange.example/token"

[catalogs.lake]
type = "iceberg_rest"
uri = "https://catalog.example"
auth = "obo"
"#,
    );
    control.reload_workspace(None, Some(&spec)).unwrap();
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "id",
        goose_ir::DataType::Int64,
        false,
    )]);
    let batch = goose_vector::RowVector::new(
        Arc::new(schema.clone()),
        vec![
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int64,
                &[goose_ir::ScalarValue::Int64(7)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    control
        .catalog
        .register_memory("lake.ns.items", schema.clone(), vec![batch.clone()]);
    control
        .catalog
        .register_memory("plain_items", schema, vec![batch]);

    let mut delegated_session = control.session_overlay();
    delegated_session.set_caller_for_test(Some(goose_io::test_utils::auth::caller_identity(
        "ann",
        "obo-jwt-delegated",
        4_000_000_000,
    )));
    let before = control.result_cache_stats();
    for _ in 0..2 {
        let res = delegated_session
            .execute_sql("SELECT id FROM lake.ns.items", Some(10))
            .unwrap();
        assert!(!res.result_cache_hit);
        assert_eq!(res.rows, vec![vec![serde_json::json!(7)]]);
    }
    let after_delegated = control.result_cache_stats();
    assert_eq!(after_delegated.entries, before.entries);
    assert!(after_delegated.bypasses >= before.bypasses + 2);

    assert!(
        !delegated_session
            .execute_sql("SELECT id FROM plain_items", None)
            .unwrap()
            .result_cache_hit
    );
    assert!(
        delegated_session
            .execute_sql("SELECT id FROM plain_items", None)
            .unwrap()
            .result_cache_hit
    );
}
