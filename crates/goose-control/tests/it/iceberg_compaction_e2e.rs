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

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::http_request;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::DriverSinkWriter;
use goose_io::IcebergTableSource;
use goose_io::SinkConfig;
use goose_io::SinkFormat;
use goose_io::SinkWriteMode;
use goose_io::commit_sink;
use goose_io::staging_dir_for;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

use crate::common::test_dir::TestDir;

fn make_sales_batch(schema: &Arc<Schema>, start_id: i32, count: usize) -> RowVector {
    let regions = ["us", "eu", "ap"];
    let ids: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Int32(start_id + i as i32))
        .collect();
    let regs: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Utf8(regions[i % regions.len()].into()))
        .collect();
    let amts: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Float64(((start_id as usize + i) * 10) as f64 + 0.5))
        .collect();
    RowVector::new(
        Arc::clone(schema),
        vec![
            Vector::from_scalars(&DataType::Int32, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regs).unwrap(),
            Vector::from_scalars(&DataType::Float64, &amts).unwrap(),
        ],
    )
    .unwrap()
}

fn append_iceberg_batch(
    table_dir: &PathBuf,
    schema: &Arc<Schema>,
    batch: &RowVector,
    mode: SinkWriteMode,
    run: &str,
) {
    let mut cfg = SinkConfig::new(table_dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = mode;
    cfg.partition_by = vec!["region".into()];
    let staging = staging_dir_for(table_dir, run);
    let mut w = DriverSinkWriter::new(cfg.clone(), (**schema).clone(), &staging, 0, 0).unwrap();
    w.write_batch(batch).unwrap();
    let out = w.finish().unwrap();
    commit_sink(&cfg, schema, vec![out]).unwrap();
}

#[tokio::test]
async fn distributed_iceberg_data_manifest_expire_and_orphan_compaction_e2e() {
    let dir = TestDir::new("dist-full");
    let table_dir = dir.join("sales_iceberg");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
    ]));

    // Create 4 small snapshots across 3 partitions -> 12 small Parquet files & 4 fragmented
    // manifests
    for snap_idx in 0..4 {
        let batch = make_sales_batch(&schema, snap_idx * 30, 30);
        let mode = if snap_idx == 0 {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::Append
        };
        append_iceberg_batch(
            &table_dir,
            &schema,
            &batch,
            mode,
            &format!("seed_{snap_idx}"),
        );
    }

    let before_src = IcebergTableSource::open("sales", &table_dir, None).unwrap();
    assert_eq!(before_src.data_files().len(), 12);
    assert_eq!(before_src.snapshots().len(), 4);

    // Plant an unreferenced orphan file in `data/` to verify orphan GC
    let orphan_path = table_dir.join("data/stray-orphan.parquet");
    std::fs::write(&orphan_path, b"not-referenced-by-any-snapshot").unwrap();
    // REMOVE_ORPHANS without an explicit retention uses the 72-hour default; backdate the
    // planted orphan well past that window so it is eligible for deletion.
    std::fs::File::options()
        .write(true)
        .open(&orphan_path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();

    let token = "maintenance-test-token";
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(64)),
        goose_control::JobOptions {
            auth: Some(goose_control::BearerToken::new("maintenance-client".into()).unwrap()),
            cluster_auth: goose_control::BearerToken::new(token.into())
                .unwrap()
                .into(),
            ..Default::default()
        },
    )
    .unwrap();
    control
        .catalog
        .register_iceberg("sales", &table_dir, None)
        .unwrap();

    let config = ExecutionConfig::default().with_num_drivers(2);
    let start_worker = || {
        WorkerNode::start_with_storage_and_token(
            "127.0.0.1:0",
            config.clone(),
            goose_io::io_storage_provider(),
            Some(RpcAuthToken::new(token)),
        )
        .unwrap()
    };
    let mut w1 = start_worker();
    let mut w2 = start_worker();
    control
        .register_worker("w1".into(), w1.addr().to_string(), None, 2)
        .unwrap();
    control
        .register_worker("w2".into(), w2.addr().to_string(), None, 2)
        .unwrap();

    // Baseline query before compaction
    let pre_q = control
        .execute_sql(
            "SELECT region, COUNT(*), SUM(amount) FROM sales GROUP BY region ORDER BY region",
            None,
        )
        .unwrap();

    // Execute the same SQL maintenance command available to local clients.
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let base = http_server.url();
    let body = serde_json::to_vec(&json!({
        "sql": "OPTIMIZE TABLE sales WITH (DATA, MANIFESTS, EXPIRE_SNAPSHOTS, REMOVE_ORPHANS, RETAIN_LAST 1, SORT_BY 'id', PROFILE balanced)"
    })).unwrap();
    let auth = String::from("Bearer maintenance-client");
    let resp = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(&body),
        &[
            ("Content-Type", "application/json"),
            ("Authorization", &auth),
        ],
    )
    .await
    .unwrap();
    assert!(
        matches!(resp.status, 200 | 202),
        "{}: {}",
        resp.status,
        String::from_utf8_lossy(&resp.body)
    );
    let report: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
    let job_id = report["job_id"].as_str().unwrap().to_owned();
    let mut job = report;
    if resp.status == 202 {
        let mut terminal = false;
        for _ in 0..120 {
            let status = http_request(
                "GET",
                &format!("{base}/api/v1/jobs/{job_id}?wait_ms=5000"),
                None,
                &[("Authorization", &auth)],
            )
            .await
            .unwrap();
            assert_eq!(
                status.status,
                200,
                "{}",
                String::from_utf8_lossy(&status.body)
            );
            job = serde_json::from_slice(&status.body).unwrap();
            if matches!(
                job["state"].as_str(),
                Some("SUCCEEDED" | "FAILED" | "CANCELLED")
            ) {
                terminal = true;
                break;
            }
        }
        assert!(
            terminal,
            "job {job_id} did not reach a terminal state: {job}"
        );
    }
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    assert_eq!(job["routing_mode"], "DistributedCluster");
    let rows = crate::common::job_rows(
        &format!("{base}/api/v1/jobs"),
        &job_id,
        &[("Authorization", &auth)],
    )
    .await;
    assert_eq!(rows[0][1], "iceberg");

    let after = IcebergTableSource::open("sales", &table_dir, None).unwrap();
    assert_eq!(after.format_version(), 3);
    let files = after.data_files();
    assert_eq!(files.len(), 3);
    assert_eq!(files.iter().map(|file| file.record_count).sum::<i64>(), 120);
    assert_eq!(after.snapshots().len(), 1);
    assert!(!orphan_path.exists());

    // Query after compaction must match pre-compaction results bit-for-bit!
    let post_q = control
        .execute_sql(
            "SELECT region, COUNT(*), SUM(amount) FROM sales GROUP BY region ORDER BY region",
            None,
        )
        .unwrap();
    assert_eq!(pre_q.rows, post_q.rows);

    http_server.stop().await;
    w1.stop();
    w2.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_iceberg_workspace_allows_queries_and_table_inspection() {
    for file_uri in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("my lake%20x");
        let uri = if file_uri {
            goose_io::iceberg::metadata::path_to_file_uri(&root).unwrap()
        } else {
            root.to_string_lossy().into_owned()
        };
        let spec = goose_io::workspace::WorkspaceSpec::parse(&format!(
            "[catalogs.lake]\ntype='iceberg'\nuri={}\nread_only=false",
            json!(uri)
        ))
        .unwrap();
        let control = ControlPlane::new(ControlPlaneConfig::default());
        control.reload_workspace(None, Some(&spec)).unwrap();
        let server = crate::common::TestHttpServer::start(control).await;
        let query = format!("{}/api/v1/query", server.url());
        for sql in [
            "CREATE TABLE lake.sales.events (id INT)",
            "INSERT INTO lake.sales.events VALUES (42)",
            "SELECT id FROM lake.sales.events",
        ] {
            let response = goose_control::http_post_json(&query, &json!({"sql":sql}))
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(response.status, 200, "{uri}: {sql}: {body}");
            if sql.starts_with("SELECT") {
                assert_eq!(body["rows"], json!([[42]]));
            }
        }
        let retired = http_request(
            "GET",
            &format!("{}/api/v1/tables/lake.sales.events", server.url()),
            None,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(retired.status, 404);
        let fmt_resp = goose_control::http_post_json(
            &query,
            &json!({
                "sql": "SELECT format FROM system.tables WHERE catalog_name = 'lake' AND schema_name = 'sales' AND table_name = 'events'",
                "ephemeral": true
            }),
        )
        .await
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&fmt_resp.body).unwrap();
        assert_eq!(fmt_resp.status, 200, "{body}");
        assert_eq!(body["rows"], json!([["iceberg"]]));
        server.stop().await;
    }
}

/// `OPTIMIZE TABLE` compacts a table in a local `type = "iceberg"` catalog, including one
/// whose warehouse path needs percent-encoding in a `file://` URI.
#[test]
fn local_iceberg_catalog_tables_optimize_data_files() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("my lake%20x");
    let workspace = format!(
        "[defaults]\ncatalog=\"lake\"\n[catalogs.lake]\ntype=\"iceberg\"\nuri={}\nread_only=false\n",
        json!(warehouse)
    );
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .apply_workspace(
            &goose_io::workspace::WorkspaceSpec::parse(&workspace).unwrap(),
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    control
        .execute_sql("CREATE TABLE orders (id BIGINT)", None)
        .unwrap();
    for id in 1..=3 {
        control
            .execute_sql(&format!("INSERT INTO orders VALUES ({id})"), None)
            .unwrap();
    }
    let files = |control: &ControlPlane| {
        control
            .execute_sql(
                "SELECT COUNT(*) FROM iceberg_files('lake.default.orders')",
                Some(1),
            )
            .unwrap()
            .rows[0][0]
            .clone()
    };
    assert_eq!(files(&control), json!(3));

    let optimized = control
        .execute_sql("OPTIMIZE TABLE orders WITH (DATA, FORCE)", Some(10))
        .unwrap();
    assert_eq!(optimized.total_rows, 1, "{:?}", optimized.rows);
    assert_eq!(files(&control), json!(1));
    assert_eq!(
        control
            .execute_sql("SELECT COUNT(*), SUM(id) FROM orders", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(3), json!(6)]]
    );

    // An embedded session compacts the same catalog.
    let mut session = goose_dataframe::SessionContext::new();
    session
        .apply_workspace_text(&workspace, goose_io::workspace::TrustPosture::TrustedHost)
        .unwrap();
    session
        .execute_etl_sql("INSERT INTO orders VALUES (4)")
        .unwrap();
    session
        .execute_etl_sql("OPTIMIZE TABLE lake.default.orders WITH (DATA, FORCE)")
        .unwrap();
    assert_eq!(files(&control), json!(1));

    // The other maintenance actions run on the same table.
    control
        .execute_sql(
            "OPTIMIZE TABLE orders WITH (DATA, MANIFESTS, EXPIRE_SNAPSHOTS, RETAIN_LAST 1, FORCE)",
            Some(10),
        )
        .unwrap();
    control
        .execute_sql("OPTIMIZE TABLE orders", Some(10))
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT COUNT(*), SUM(id) FROM orders", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(4), json!(10)]]
    );
}

#[test]
fn rejected_background_reconcile_releases_lease() {
    let flag = Arc::new(AtomicBool::new(false));
    let task = || goose_control::background_reconcile_task(&flag, true);
    let rejected = task().unwrap();
    assert!(flag.load(Ordering::Acquire));
    assert!(task().is_none());
    drop(rejected);
    task().unwrap()();
    assert!(!flag.load(Ordering::Acquire));
}

#[tokio::test]
async fn drain_during_maintenance_authorization_cancels_compaction() {
    struct Drain(ControlPlane);
    impl goose_control::TableAuthorizer for Drain {
        fn authorize(
            &self,
            _: &goose_io::auth::Principal,
            access: goose_control::TableAccess,
            _: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), goose_control::ControlError> {
            if access == goose_control::TableAccess::Maintain {
                self.0.begin_drain();
            }
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("items");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .execute_sql(
            &format!(
                "CREATE TABLE items (id BIGINT) USING ICEBERG LOCATION '{}'",
                root.display()
            ),
            None,
        )
        .unwrap();
    for id in 1..=3 {
        control
            .execute_sql(&format!("INSERT INTO items VALUES ({id})"), None)
            .unwrap();
    }
    let snapshot = || {
        IcebergTableSource::open("items", &root, None)
            .unwrap()
            .current_snapshot_id()
            .unwrap()
    };
    let before = snapshot();
    let background = control
        .clone()
        .with_table_authorizer(Arc::new(Drain(control)));
    let err = background.auto_compact_if_idle().await.unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled, "{err}");
    assert!(background.is_draining());
    assert_eq!(snapshot(), before);
    let err = background
        .optimize_table("never_scheduled", &Default::default())
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedded_optimize_cancels_mid_flight_without_committing() {
    let s3 = Arc::new(crate::common::mock_s3::MockS3Server::default());
    let (addr, shutdown, server) =
        crate::common::mock_s3::start(Arc::clone(&s3), "compact-cancel", None).await;
    let workspace = format!(
        r#"[defaults]
catalog = "lake"

[auth.s3_lake]
type = "s3"
internal = true
region = "us-east-1"
endpoint = "http://{addr}"
url_style = "path"
access_key_id.literal = "test-ak"
secret_access_key.literal = "test-sk"

[catalogs.lake]
type = "iceberg"
uri = "s3://compact-cancel/warehouse"
auth = "s3_lake"
read_only = false
"#
    );
    let mut ctx = goose_dataframe::SessionContext::new();
    ctx.apply_workspace_text(&workspace, goose_io::workspace::TrustPosture::TrustedHost)
        .unwrap();
    let db = goose_dataframe::Database::from_context(ctx);
    let run_sql = |sql: &str| {
        let session = db.session(Default::default()).unwrap();
        let mut stream = session.query(sql, &[]).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in batch.active_indices() {
                rows.push(batch.get_row(r));
            }
        }
        rows
    };
    run_sql("CREATE TABLE items (id BIGINT)");
    for id in 1..=3 {
        run_sql(&format!("INSERT INTO items VALUES ({id})"));
    }
    let snapshot_count =
        || run_sql("SELECT COUNT(*) FROM iceberg_snapshots('lake.default.items')")[0][0].clone();
    let file_count =
        || run_sql("SELECT COUNT(*) FROM iceberg_files('lake.default.items')")[0][0].clone();
    let before_snaps = snapshot_count();
    assert_eq!(file_count(), ScalarValue::Int64(3));

    // Pause mid-flight right as compaction writes its compacted Parquet object to S3.
    let items_data_prefix = s3
        .keys_with_prefix("warehouse/default/items")
        .into_iter()
        .find_map(|key| {
            key.split_once("/data/")
                .map(|(root, _)| format!("{root}/data/"))
        })
        .expect("items table data prefix");
    for threads in [1, 4] {
        let put = s3.pause_next("PUT", &items_data_prefix);
        let session = Arc::new(
            db.session(goose_dataframe::SessionOptions::new().with_num_threads(threads))
                .unwrap(),
        );
        let cancel_session = Arc::clone(&session);
        let optimize = tokio::task::spawn_blocking(move || {
            session
                .query("OPTIMIZE TABLE items WITH (DATA, FORCE)", &[])
                .map(|_| ())
        });
        put.wait().await;
        cancel_session.cancel();
        put.release.set();
        let err = optimize.await.unwrap().unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Cancelled, "{err}");
        assert_eq!(snapshot_count(), before_snaps);
        assert_eq!(file_count(), ScalarValue::Int64(3));
    }

    // A fresh uncancelled OPTIMIZE succeeds cleanly on the untouched snapshot.
    run_sql("OPTIMIZE TABLE items WITH (DATA, FORCE)");
    assert_eq!(file_count(), ScalarValue::Int64(1));

    shutdown.request_shutdown();
    server.await.unwrap();
}
