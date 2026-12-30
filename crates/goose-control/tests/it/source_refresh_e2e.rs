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

//! Refreshing the remote tables of one statement: concurrency, atomic publication, files that
//! change underneath it, and the planning phase timings it reports.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::PoolConfig;
use goose_control::RoutingMode;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::runtime::SimClock;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::parquet_fixture::rows_from_columns;

const BUCKET: &str = "source-refresh";
const TABLES: usize = 4;
const TOTAL: &str = "SELECT (SELECT SUM(v) FROM t0) + (SELECT SUM(v) FROM t1) \
                     + (SELECT SUM(v) FROM t2) + (SELECT SUM(v) FROM t3)";

fn parquet(value: i64) -> Vec<u8> {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(value)]]);
    let file = tempfile::NamedTempFile::new().unwrap();
    write_parquet_file(file.path(), &schema, &[batch], 1024).unwrap();
    std::fs::read(file.path()).unwrap()
}

fn part(table: usize, part: usize) -> String {
    format!("tables/t{table}/part-{part}.parquet")
}

fn register(control: &ControlPlane, endpoint: &str, tables: usize) {
    let credentials = StorageCredentials::from_properties(
        format!("s3://{BUCKET}"),
        HashMap::from([
            ("s3.access-key-id".into(), "key".into()),
            ("s3.secret-access-key".into(), "secret".into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.endpoint".into(), endpoint.to_owned()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap();
    for table in 0..tables {
        control
            .catalog
            .register_parquet_locations(
                format!("t{table}"),
                vec![format!("s3://{BUCKET}/tables/t{table}")],
                credentials.clone(),
            )
            .unwrap();
    }
}

/// Runs `test` on a blocking thread against tables that each hold one file with the value 1.
async fn with_tables(test: impl FnOnce(&Arc<MockS3Server>, &str) + Send + 'static) {
    let objects = (0..TABLES).map(|table| (part(table, 0), parquet(1)));
    let store = Arc::new(MockS3Server::new(objects.collect()));
    let (addr, shutdown, service) = common::mock_s3::start(Arc::clone(&store), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        // Refresh helpers are shared by a host, so other tests must not occupy them.
        let _host = GlobalContext::builder_from_host().build().enter();
        test(&store, &format!("http://{addr}"));
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    service.await.unwrap();
}

fn paths(control: &ControlPlane) -> Vec<Vec<String>> {
    (0..TABLES)
        .map(|table| {
            control
                .catalog
                .get_table(&format!("t{table}"))
                .unwrap()
                .paths
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_statement_lists_its_tables_concurrently_and_refreshes_all_of_them() {
    with_tables(|store, endpoint| {
        let control = ControlPlane::new(ControlPlaneConfig::default());
        register(&control, endpoint, TABLES);
        assert_eq!(
            control.execute_sql(TOTAL, Some(1)).unwrap().rows,
            [[json!(4)]]
        );
        for table in 0..TABLES {
            store.insert(part(table, 1), parquet(10));
        }
        store.require_concurrent_lists(TABLES);
        assert_eq!(
            control.execute_sql(TOTAL, Some(1)).unwrap().rows,
            [[json!(44)]]
        );
        assert!(paths(&control).iter().all(|paths| paths.len() == 2));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_table_leaves_every_table_as_it_was() {
    with_tables(|store, endpoint| {
        let control = ControlPlane::new(ControlPlaneConfig::default());
        register(&control, endpoint, TABLES);
        let before = paths(&control);
        for table in 0..TABLES {
            store.insert(part(table, 1), parquet(10));
        }
        // Every table is being refreshed when the last one fails.
        store.require_concurrent_lists(TABLES);
        let last: &'static str = "t3/part-0.parquet";
        store.head_errors.lock().push((last, "403 Forbidden"));
        let error = control.execute_sql(TOTAL, Some(1)).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired, "{error}");
        assert_eq!(paths(&control), before);

        assert_eq!(
            control.execute_sql(TOTAL, Some(1)).unwrap().rows,
            [[json!(44)]]
        );
        assert!(paths(&control).iter().all(|paths| paths.len() == 2));
    })
    .await;
}

/// Replaces a file while its table is being checked (the first LIST) or reopened (the second).
#[tokio::test(flavor = "multi_thread")]
async fn a_file_replaced_during_the_refresh_yields_the_version_of_its_final_content() {
    with_tables(|store, endpoint| {
        let names: Vec<String> = (0..TABLES).map(|table| format!("t{table}")).collect();
        let fingerprints = |control: &ControlPlane| -> Vec<String> {
            names
                .iter()
                .map(|name| {
                    control
                        .catalog
                        .get_table(name)
                        .unwrap()
                        .registration_fingerprint_for_test()
                })
                .collect()
        };
        for replace_at in [1, 2] {
            *store.on_list.lock() = None;
            store.insert(part(1, 0), parquet(1));
            let control = ControlPlane::new(ControlPlaneConfig::default());
            register(&control, endpoint, TABLES);
            let before = fingerprints(&control);

            // The second listing happens only for a table that has already changed.
            if replace_at == 2 {
                store.insert(part(1, 0), parquet(50));
            }
            let lists = AtomicUsize::new(0);
            let replacement = parquet(100);
            *store.on_list.lock() = Some(Arc::new(move |store, prefix| {
                if prefix.starts_with("tables/t1/")
                    && lists.fetch_add(1, Ordering::AcqRel) + 1 == replace_at
                {
                    store.insert(part(1, 0), replacement.clone());
                }
            }));
            assert_eq!(
                control.execute_sql(TOTAL, Some(1)).unwrap().rows,
                [[json!(103)]]
            );

            let after = fingerprints(&control);
            for table in 0..TABLES {
                assert_eq!(before[table] == after[table], table != 1, "t{table}");
            }
            let reference = ControlPlane::new(ControlPlaneConfig::default());
            register(&reference, endpoint, TABLES);
            assert_eq!(after, fingerprints(&reference));
        }
    })
    .await;
}

fn counter(control: &ControlPlane, name: &str) -> f64 {
    control
        .prometheus_metrics()
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("missing {name}"))
}

/// Waits are measured on a virtual clock that only the listing and the queued lease advance.
#[tokio::test(flavor = "multi_thread")]
async fn planning_phases_report_refresh_lease_and_planner_time_separately() {
    const REFRESH_NS: u64 = 3_000_000_000;
    const LEASE_NS: u64 = 2_000_000_000;
    with_tables(|store, endpoint| {
        let clock = Arc::new(SimClock::new(1));
        let context = GlobalContext::builder_from_host()
            .monotonic_clock(clock.clone())
            .build();
        let _context = context.enter();
        let control =
            ControlPlane::new(ControlPlaneConfig::default()).with_global_context(context.clone());
        register(&control, endpoint, 1);
        let guard = control
            .cluster
            .start_pool(PoolConfig {
                scale_out_threshold_bytes: 1,
                slots_per_worker: 1,
                ..Default::default()
            })
            .unwrap();
        let mut worker = common::registered_worker(&control, "worker", None);

        let counters = || {
            [
                "goose_query_source_refresh_seconds_total",
                "goose_query_worker_lease_seconds_total",
                "goose_query_planner_cpu_seconds_total",
            ]
            .map(|name| counter(&control, name))
        };
        // Runs `sql` while the only worker slot is taken for `LEASE_NS`.
        let run_queued = |sql: &str| {
            let held = guard
                .pool_for_test()
                .acquire(&control.cluster, "holder", 1, 1, None, |_| Ok(()))
                .unwrap();
            std::thread::scope(|scope| {
                let query = scope.spawn(|| {
                    let _context = context.enter();
                    control.execute_sql(sql, Some(1)).unwrap()
                });
                while control.cluster.cluster_metrics().queued_jobs == 0 {
                    assert!(!query.is_finished(), "the query must wait for the lease");
                    std::thread::yield_now();
                }
                clock.advance_by(LEASE_NS);
                drop(held);
                let response = query.join().unwrap();
                assert_eq!(response.routing_mode, RoutingMode::DistributedCluster);
                response
            })
        };
        assert_eq!(counters(), [0.0; 3]);

        let advance = clock.clone();
        *store.on_list.lock() = Some(Arc::new(move |_, _| {
            advance.advance_by(REFRESH_NS);
        }));
        let response = run_queued("SELECT SUM(v) FROM t0");
        assert_eq!(response.rows, [[json!(1)]]);
        let planning = response.profile.unwrap().query_timing_ns.unwrap();
        let [refresh, lease, planner] = counters();
        assert_eq!((refresh, lease), (3.0, 2.0));
        assert!(planner > 0.0 && planner <= planning.planning_ns as f64 / 1e9);

        // EXPLAIN plans against the registered files without refreshing them.
        let response = run_queued("EXPLAIN ANALYZE FORMAT JSON SELECT SUM(v) FROM t0");
        let profile: serde_json::Value =
            serde_json::from_str(response.explain_text.as_deref().unwrap()).unwrap();
        let [planning, refresh, lease, planner] = [
            "planning_ns",
            "source_refresh_ns",
            "worker_lease_ns",
            "planner_cpu_ns",
        ]
        .map(|key| -> u64 { profile["metrics"][key].as_str().unwrap().parse().unwrap() });
        assert_eq!((refresh, lease), (0, LEASE_NS));
        assert!(planner > 0 && planner <= planning, "{planner} {planning}");
        assert_eq!(counters()[..2], [3.0, 4.0]);
        worker.stop();
    })
    .await;
}
