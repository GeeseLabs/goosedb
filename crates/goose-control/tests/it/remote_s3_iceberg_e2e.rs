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

//! End-to-end integration test exercising real Apache OpenDAL S3 transport, AWS SigV4 signing with
//! vended session tokens, Iceberg REST OAuth2 `client_credentials` refresh, remote `s3://` Iceberg
//! v3 tables (including Puffin Roaring64 Deletion Vectors), `cache2` `CachingObjectStore` L1/L2
//! cache hits on repeated queries, distributed `WorkerNode` execution with independent worker
//! `GrantResolver`, and direct `SELECT * FROM 's3://...'` remote Parquet scans.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::RoutingMode;
use goose_exec::ExecutionConfig;
use goose_io::LocalFileStore;
use goose_io::caching::CacheSettings;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::close_process_cache;
use goose_io::caching::install_process_cache;
use goose_io::caching::process_cache;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::rest_client::IcebergRestClient;
use goose_session::SessionContext;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::parquet_fixture::rows_from_columns;
use crate::worker_fixture::local_worker;

#[path = "../../../goose-dataframe/tests/common/iceberg.rs"]
mod checks;

const EXPECTED_ACCESS_KEY: &str = "vended-ak-id";
const EXPECTED_SECRET_KEY: &str = "vended-sk-secret";
const EXPECTED_SESSION_TOKEN: &str = "vended-session-token-xyz";
const ROTATED_SESSION_TOKEN: &str = "vended-session-token-v2";
const TEST_BUCKET: &str = "test-bucket";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_pruning_and_compaction_diagnostics_over_opendal() {
    let (_, objects) = build_remote_s3_iceberg_v3_objects("diagnostics/orders");
    let store = Arc::new(MockS3Server::new(objects));
    let (addr, shutdown, handle) = common::mock_s3::start(store.clone(), TEST_BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let root = format!("s3://{TEST_BUCKET}/diagnostics");
        let credentials = StorageCredentials::from_properties(
            format!("s3://{TEST_BUCKET}"),
            HashMap::from([
                ("s3.endpoint".into(), format!("http://{addr}")),
                ("s3.access-key-id".into(), EXPECTED_ACCESS_KEY.into()),
                ("s3.secret-access-key".into(), EXPECTED_SECRET_KEY.into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap();
        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1))
            .with_storage_credentials(credentials.clone());
        checks::create_readings(&mut ctx, &format!("{root}/readings"));
        store.clear_get_log();
        checks::check_pruning(&mut ctx, || {
            let reads = store.recorded_gets();
            assert!(reads.iter().any(|key| key.ends_with(".avro")), "{reads:?}");
            assert!(
                reads.iter().all(|key| key.contains("/metadata/")),
                "{reads:?}"
            );
        });
        checks::check_codec(&mut ctx, &format!("{root}/samples"));
        let orders = format!("{root}/orders");
        ctx.register_iceberg_location("orders", &orders, None, credentials)
            .unwrap();
        checks::check_delete_compaction(&mut ctx, &orders);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_removal_preserves_canonical_version_hint_and_checks_age() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(
        Arc::clone(&state),
        TEST_BUCKET,
        Some((EXPECTED_ACCESS_KEY, EXPECTED_SESSION_TOKEN)),
    )
    .await;
    let credentials = StorageCredentials::from_properties(
        format!("s3://{TEST_BUCKET}/retention"),
        HashMap::from([
            ("s3.access-key-id".into(), EXPECTED_ACCESS_KEY.into()),
            ("s3.secret-access-key".into(), EXPECTED_SECRET_KEY.into()),
            ("s3.session-token".into(), EXPECTED_SESSION_TOKEN.into()),
            ("s3.endpoint".into(), format!("http://{addr}")),
            ("s3.region".into(), "us-east-1".into()),
        ]),
    )
    .unwrap();
    let bg = state.clone();
    tokio::task::spawn_blocking(move || {
        let location = format!("S3A://{TEST_BUCKET}/retention");
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        goose_lakehouse::IcebergTableWriter::create_empty_table_location(
            &location,
            &schema,
            &[],
            3,
            false,
            &credentials,
        )
        .unwrap();
        bg.insert("retention/metadata/unreferenced.txt", b"extra".to_vec());
        // Ad-hoc orphan retention enforces a 24-hour floor.
        let too_short = goose_lakehouse::iceberg::remove_orphan_files_location(
            &location,
            Some(0),
            false,
            &credentials,
            &goose_ir::WriteOriginWire::Adhoc,
        )
        .unwrap_err();
        assert_eq!(too_short.code, goose_ir::ErrorCode::InvalidSql);
        assert!(
            too_short.message.contains("at least 24 hours"),
            "{too_short}"
        );
        // The mock lists objects with a modification time of 2026-01-01 00:00:00 UTC.
        let cleanup = |elapsed_secs: u64, dry_run| {
            let now_secs = 1_767_225_600 + elapsed_secs;
            let now = std::time::UNIX_EPOCH + std::time::Duration::from_secs(now_secs);
            let _clock = goose_ir::GlobalContext::builder_from_host()
                .fixed_time(now)
                .build()
                .enter();
            goose_lakehouse::iceberg::remove_orphan_files_location(
                &location,
                Some(86_400_000),
                dry_run,
                &credentials,
                &goose_ir::WriteOriginWire::Adhoc,
            )
            .unwrap()
        };
        assert_eq!(cleanup(86_399, true).orphan_files_found, 0);
        assert_eq!(cleanup(86_400, true).orphan_files_found, 0);
        bg.clear_counts();
        let removed = cleanup(86_401, false);
        assert!(
            bg.snapshot_get_counts()
                .iter()
                .any(|(key, count)| { key.ends_with(".metadata.json") && *count >= 2 }),
            "expected a fresh metadata read before deletion"
        );
        assert_eq!(removed.orphan_files_deleted, 1);
        assert_eq!(
            removed.orphan_paths,
            vec![format!(
                "s3://{TEST_BUCKET}/retention/metadata/unreferenced.txt"
            )]
        );
        assert!(
            bg.keys_with_prefix("retention/metadata/")
                .iter()
                .any(|key| key.ends_with("/version-hint.text"))
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

fn build_remote_s3_iceberg_v3_objects(prefix: &str) -> (String, HashMap<String, Vec<u8>>) {
    common::iceberg_v3::build_s3_iceberg_v3(
        TEST_BUCKET,
        prefix,
        &[
            (1, "us", 100),
            (2, "us", 999),
            (3, "us", 300),
            (10, "eu", 50),
            (20, "eu", 75),
        ],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_s3_iceberg_rest_vended_creds_cache2_and_distributed_worker_e2e() {
    goose_ir::GlobalContext::builder_from_host()
        .build()
        .scope(check_isolated_remote_cache())
        .await;
}

fn spawn_with_test_context<T: Send + 'static>(
    run: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let global = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        run()
    })
}

async fn check_isolated_remote_cache() {
    let prefix = "warehouse/orders";
    let (meta_uri, mut s3_objects) = build_remote_s3_iceberg_v3_objects(prefix);

    // Also upload a standalone remote Parquet file for `SELECT * FROM 's3://...'` testing.
    let pq_tmp =
        std::env::temp_dir().join(format!("goose_s3_pq_{}.parquet", goose_io::new_run_id()));
    let pq_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let pq_batch = rows_from_columns(
        &pq_schema,
        &[
            &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            &[ScalarValue::Int64(40), ScalarValue::Int64(2)],
        ],
    );
    write_parquet_file(&pq_tmp, &pq_schema, &[pq_batch], 1024).unwrap();
    let pq_bytes = std::fs::read(&pq_tmp).unwrap();
    s3_objects.insert(format!("{prefix}/raw/direct.parquet"), pq_bytes.clone());
    // Also upload under a space-containing Hive partition key (exercising `%20` percent decoding).
    s3_objects.insert(
        format!("{prefix}/cities/city=San Jose/part.parquet"),
        pq_bytes.clone(),
    );
    std::fs::remove_file(&pq_tmp).unwrap();

    let s3_state = Arc::new(MockS3Server::new(s3_objects));
    let (s3_addr, s3_shutdown, s3_handle) = common::mock_s3::start(
        Arc::clone(&s3_state),
        TEST_BUCKET,
        Some((EXPECTED_ACCESS_KEY, EXPECTED_SESSION_TOKEN)),
    )
    .await;
    let s3_endpoint = format!("http://{s3_addr}");

    // Start in-process mock Iceberg REST server issuing OAuth2 tokens + rotatable vended S3 creds.
    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_bg = Arc::clone(&oauth_calls);
    let rest_sts_token = Arc::new(RwLock::new(EXPECTED_SESSION_TOKEN.to_owned()));
    let rest_sts_token_bg = Arc::clone(&rest_sts_token);
    let meta_uri_bg = meta_uri.clone();
    let s3_endpoint_bg = s3_endpoint.clone();

    let rest = common::mock_rest::MockIcebergRestServer::start(move |_, method, path, req| {
        match (method, path) {
            ("POST", "/v1/oauth/tokens") => {
                let seq = oauth_calls_bg.fetch_add(1, Ordering::SeqCst) + 1;
                (
                    200,
                    json!({"access_token": format!("rest-tok-{seq}"), "expires_in": 3600})
                        .to_string(),
                )
            }
            ("GET", "/operator/v1/config?warehouse=archive%20lake") => {
                (200, json!({"overrides": {"prefix": "archive"}}).to_string())
            }
            ("GET", "/operator/v1/archive/namespaces/lake/tables/orders") => {
                (200, json!({"metadata-location": meta_uri_bg}).to_string())
            }
            ("GET", "/v1/namespaces") => {
                if req.contains("Bearer rest-tok-1") {
                    // Force one 401 refresh cycle to prove OAuth2 recovery!
                    (401, json!({"error": "token rotated"}).to_string())
                } else {
                    assert!(req.contains("Bearer rest-tok-2"));
                    (200, json!({"namespaces": [["lake"]]}).to_string())
                }
            }
            ("GET", "/v1/namespaces/lake/tables") => (
                200,
                json!({"identifiers": [{"namespace": ["lake"], "name": "orders"}]}).to_string(),
            ),
            ("GET", "/v1/namespaces/lake/tables/orders") => {
                assert!(
                    req.to_ascii_lowercase()
                        .contains("x-iceberg-access-delegation: vended-credentials")
                );
                let cur_tok = rest_sts_token_bg.read().unwrap().clone();
                (
                    200,
                    json!({
                        "metadata-location": meta_uri_bg,
                        "storage-credentials": [{
                            "prefix": format!("s3://{TEST_BUCKET}/{prefix}"),
                            "config": {
                                "s3.access-key-id": EXPECTED_ACCESS_KEY,
                                "s3.secret-access-key": EXPECTED_SECRET_KEY,
                                "s3.session-token": cur_tok,
                                "s3.region": "us-east-1",
                                "s3.endpoint": s3_endpoint_bg,
                                "s3.path-style-access": "true",
                                "expiration-time": "2500000000000"
                            }
                        }]
                    })
                    .to_string(),
                )
            }
            _ => (404, json!({"error": "not found"}).to_string()),
        }
    })
    .await;
    let rest_addr = rest.addr;

    // Install process-wide `cache2` CachingObjectStore so every OpenDAL S3 read is cached!
    let cache_dir =
        std::env::temp_dir().join(format!("goose_s3_cache2_{}", goose_io::new_run_id()));
    let cache_settings = CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 4 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let cache = Arc::new(
        CachingObjectStore::open(
            &cache_dir,
            &cache_settings,
            Arc::new(LocalFileStore::default()),
        )
        .await
        .unwrap(),
    );
    install_process_cache(cache).unwrap();

    // 1. Discover & register the remote `s3://` Iceberg v3 table via IcebergRestClient (OAuth2 +
    //    vended S3 credentials).
    let rest_url = format!("http://{rest_addr}");
    // A confined server can read the operator's object warehouse and a non-vending catalog.
    let confined = ControlPlane::new(ControlPlaneConfig::default());
    let non_vending = format!(
        r#"[auth.host_storage]
type="s3"
access_key_id.literal="{EXPECTED_ACCESS_KEY}"
secret_access_key.literal="{EXPECTED_SECRET_KEY}"
session_token.literal="{EXPECTED_SESSION_TOKEN}"
endpoint="{s3_endpoint}"
region="us-east-1"
url_style="path"
[catalogs.delegated]
type="iceberg_rest"
uri="{rest_url}/operator"
warehouse="archive lake"
read_only=false"#
    );
    let scoped = format!(
        r#"[auth.scoped_storage]
type="s3"
access_key_id.literal="{EXPECTED_ACCESS_KEY}"
secret_access_key.literal="{EXPECTED_SECRET_KEY}"
session_token.literal="{EXPECTED_SESSION_TOKEN}"
endpoint="{s3_endpoint}"
region="us-east-1"
url_style="path"
scope="s3://{TEST_BUCKET}/{prefix}/raw""#
    );
    let scoped_sql = format!(
        "SELECT SUM(val) FROM read_parquet('s3://{TEST_BUCKET}/{prefix}/raw/direct.parquet')"
    );
    spawn_with_test_context(move || {
        confined
            .reload_workspace(
                Some(&format!("s3://{TEST_BUCKET}/warehouse")),
                Some(&crate::common::workspace(&format!(
                    "{non_vending}\n{scoped}"
                ))),
            )
            .unwrap();
        let exposed = confined.session_overlay();
        for sql in [
            "SELECT COUNT(*) FROM orders",
            "SELECT COUNT(*) FROM delegated.lake.orders",
        ] {
            let res = exposed.execute_sql(sql, Some(1)).unwrap();
            assert_eq!(res.rows, vec![vec![json!(4)]]);
        }
        assert_eq!(
            exposed.execute_sql(&scoped_sql, Some(1)).unwrap().rows,
            vec![vec![json!(42)]]
        );
    })
    .await
    .unwrap();

    let rest_client = IcebergRestClient::new(&rest_url).with_oauth_client_credentials(
        "goose-e2e",
        "secret-e2e",
        Some("catalog".into()),
    );
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "serve".into(),
        num_threads: 2,
        scale_out_threshold_bytes: 0, // route distributed once a worker joins!
        ..Default::default()
    })
    .with_global_context(goose_ir::GlobalContext::current());
    assert_eq!(
        rest_client.list_namespaces().await.unwrap(),
        vec![vec!["lake".to_owned()]]
    );
    assert_eq!(
        oauth_calls.load(Ordering::SeqCst),
        2,
        "401 must trigger OAuth2 refresh"
    );
    control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(&format!(
                r#"[defaults]
catalog="remote.lake"
[auth.catalog_auth]
type="oauth2"
client_id.literal="goose-e2e"
client_secret.literal="secret-e2e"
scope="catalog"
token_url="{rest_url}/v1/oauth/tokens"
[catalogs.remote]
type="iceberg_rest"
uri="{rest_url}"
auth="catalog_auth"
read_only=false"#
            ))),
        )
        .unwrap();
    let mounted = control.clone();
    let control = control.session_overlay();

    // 2. Local SQL query over remote `s3://` Iceberg v3 table (verifying Puffin DV deleted id=2).
    let ctrl_q1 = control.clone();
    let resp1 = spawn_with_test_context(move || {
        ctrl_q1.execute_sql(
            "SELECT id, region, amount FROM orders ORDER BY id",
            Some(100),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resp1.routing_mode, RoutingMode::LocalScaleUp);
    assert_eq!(resp1.total_rows, 4);
    assert_eq!(
        resp1.rows,
        vec![
            vec![json!(1), json!("us"), json!(100)],
            vec![json!(3), json!("us"), json!(300)],
            vec![json!(10), json!("eu"), json!(50)],
            vec![json!(20), json!("eu"), json!(75)],
        ]
    );
    assert!(
        s3_state.signed_with_session_token.load(Ordering::Relaxed) > 0,
        "Mock S3 must have received AWS SigV4 signed requests with x-amz-security-token"
    );

    // 3. A reader joining a pending fill can reuse the bytes without recording
    // a tier hit. Measure the repeated query after publication.
    process_cache().unwrap().wait_for_scan_refills().await;
    let gets_after_first = s3_state.get_requests.load(Ordering::Relaxed);
    let cache_before = process_cache().unwrap().stats().unwrap();
    let ctrl_q2 = control.clone();
    let resp2 = spawn_with_test_context(move || {
        ctrl_q2.execute_sql("SELECT SUM(amount) AS total_amt FROM orders", Some(10))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resp2.rows, vec![vec![json!(525)]]);
    let gets_after_second = s3_state.get_requests.load(Ordering::Relaxed);
    let cache_after = process_cache().unwrap().stats().unwrap();
    assert_eq!(
        gets_after_second, gets_after_first,
        "Repeated query must be served from cache2 without issuing new S3 GETs"
    );
    assert!(
        (cache_after.l1_hits + cache_after.l2_hits) > (cache_before.l1_hits + cache_before.l2_hits),
        "Expected cache2 hits to increase: before={cache_before:?}, after={cache_after:?}"
    );

    // 4. Start a catalog-free distributed WorkerNode (zero GrantResolver, zero REST client, zero
    //    catalog sync). Vended STS S3 credentials ride inside each stage's `EncodedStageScan`.
    let mut worker = local_worker(ExecutionConfig::default());
    let worker_addr = worker.addr();
    let ctrl_reg = control.clone();
    spawn_with_test_context(move || {
        ctrl_reg.register_worker("s3-worker-1".into(), worker_addr, None, 2)
    })
    .await
    .unwrap()
    .unwrap();

    let ctrl_dist = control.clone();
    let resp_dist = spawn_with_test_context(move || {
        ctrl_dist.execute_sql(
            "SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region ORDER BY region",
            Some(10),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resp_dist.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        resp_dist.rows,
        vec![
            vec![json!("eu"), json!(2), json!(125)],
            vec![json!("us"), json!(2), json!(400)],
        ]
    );

    let mut second_worker = local_worker(ExecutionConfig::default());
    let worker_addr = second_worker.addr();
    let mount_sql = format!(
        r#"[defaults]
catalog="attached.lake"
[catalogs.attached]
type="iceberg_rest"
uri="{rest_url}"
read_only=false"#
    );
    let via_mount = spawn_with_test_context(move || {
        mounted.register_worker("s3-worker-2".into(), worker_addr, None, 2).unwrap();
        mounted.reload_workspace(None,Some(&crate::common::workspace(&mount_sql))).unwrap();
        let exposed = mounted.session_overlay();
        exposed.execute_sql(
            "SELECT region, COUNT(*), SUM(amount) FROM attached.lake.orders GROUP BY region ORDER BY region",
            Some(10),
        ).unwrap()
    }).await.unwrap();
    assert_eq!(via_mount.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(via_mount.rows, resp_dist.rows);
    control.cluster.drain_worker("s3-worker-2").unwrap();
    second_worker.stop();

    // 5. STS vended credential rotation when the Iceberg metadata/snapshot is UNCHANGED: Rotate the
    //    expected S3 session token so the old grant fails with 403, rotate the REST catalog's
    //    vended token to match, keep the exact same metadata file & ETag, and verify
    //    `refresh_source` propagates the new STS credentials to BOTH coordinator and worker!
    *s3_state.expected_session_token.write().unwrap() = ROTATED_SESSION_TOKEN.to_owned();
    *rest_sts_token.write().unwrap() = ROTATED_SESSION_TOKEN.to_owned();
    control.catalog.clear_adhoc_sources();
    let heads_before_rot = s3_state.head_requests.load(Ordering::Relaxed);
    let ctrl_rot = control.clone();
    let resp_rot = spawn_with_test_context(move || {
        ctrl_rot.execute_sql("SELECT MAX(amount) AS max_amt FROM orders", Some(10))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resp_rot.rows, vec![vec![json!(300)]]);
    assert!(
        s3_state.head_requests.load(Ordering::Relaxed) > heads_before_rot,
        "Rotated STS session token must have been verified via signed S3 HEAD"
    );

    // 6. Direct SQL `SELECT * FROM 's3://...'` remote Parquet read including `%20` percent-encoded
    //    partition paths, plus AuthRequired propagation (never misreported as TableNotFound).
    let make_direct_creds = |ep: &str, tok: &str| {
        StorageCredentials::from_properties(
            format!("s3://{TEST_BUCKET}/{prefix}"),
            HashMap::from([
                ("s3.access-key-id".into(), EXPECTED_ACCESS_KEY.into()),
                ("s3.secret-access-key".into(), EXPECTED_SECRET_KEY.into()),
                ("s3.session-token".into(), tok.into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.endpoint".into(), ep.into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap()
    };
    let direct_creds = make_direct_creds(&s3_endpoint, ROTATED_SESSION_TOKEN);
    let direct_uri = format!("s3://{TEST_BUCKET}/{prefix}/raw/direct.parquet");
    let encoded_uri = format!("s3://{TEST_BUCKET}/{prefix}/cities/city=San%20Jose/part.parquet");
    let direct_sql = format!("SELECT COUNT(*), SUM(val) FROM '{direct_uri}'");
    let encoded_sql = format!("SELECT COUNT(*), SUM(val) FROM '{encoded_uri}'");
    let creds_for_direct = direct_creds.clone();
    let (direct_out, encoded_out, forbidden_err) = spawn_with_test_context(move || {
        let ctx = SessionContext::new().with_storage_credentials(creds_for_direct);
        let r1 = ctx.fork().execute_etl_sql(&direct_sql).unwrap();
        let r2 = ctx.fork().execute_etl_sql(&encoded_sql).unwrap();
        let err = ctx
            .fork()
            .execute_etl_sql("SELECT * FROM 's3://other-private-bucket/secret.parquet'")
            .unwrap_err();
        (r1, r2, err)
    })
    .await
    .unwrap();
    for out in [direct_out, encoded_out] {
        match out {
            goose_session::SqlOutput::Rows { batches, .. } => {
                assert_eq!(batches.len(), 1);
                let row = batches[0].compact().get_row(0);
                assert_eq!(row[0], ScalarValue::Int64(2));
                assert_eq!(row[1], ScalarValue::Int64(42));
            }
            other => panic!("Expected Rows output, got {other:?}"),
        }
    }
    assert_eq!(
        forbidden_err.code,
        ErrorCode::AuthRequired,
        "Out-of-prefix s3:// SQL read must surface AuthRequired, not TableNotFound: {forbidden_err}"
    );

    // 7. `file://` URI support (including `%20` spaces) via both SessionContext and ControlCatalog.
    let file_dir = std::env::temp_dir().join(format!(
        "goose_file_uri_{}/city=San Jose",
        goose_io::new_run_id()
    ));
    std::fs::create_dir_all(&file_dir).unwrap();
    let local_pq = file_dir.join("local.parquet");
    std::fs::write(&local_pq, &pq_bytes).unwrap();
    let file_uri = format!("file://{}", local_pq.to_string_lossy().replace(' ', "%20"));
    let file_sql = format!("SELECT COUNT(*), SUM(val) FROM '{file_uri}'");
    let file_uri_for_cat = file_uri.clone();
    let ctrl_file = control.clone();
    let file_rows = spawn_with_test_context(move || {
        let ctx = SessionContext::new();
        let out = ctx.fork().execute_etl_sql(&file_sql).unwrap();
        ctrl_file
            .catalog
            .register_parquet_locations(
                "local_file_uri_tbl",
                vec![file_uri_for_cat],
                Default::default(),
            )
            .unwrap();
        let ctrl_out = ctrl_file
            .execute_sql(
                "SELECT COUNT(*), SUM(val) FROM local_file_uri_tbl",
                Some(10),
            )
            .unwrap();
        (out, ctrl_out)
    })
    .await
    .unwrap();
    assert_eq!(file_rows.1.rows, vec![vec![json!(2), json!(42)]]);
    match file_rows.0 {
        goose_session::SqlOutput::Rows { batches, .. } => {
            let row = batches[0].compact().get_row(0);
            assert_eq!(row[0], ScalarValue::Int64(2));
            assert_eq!(row[1], ScalarValue::Int64(42));
        }
        other => panic!("Expected Rows output for file:// URI, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(file_dir.parent().unwrap());

    // 8. Distributed `RegisterParquet` carrying `StorageCredentials` + remote Parquet prefix
    //    `refresh_source` discovering newly added `.parquet` files under `s3://.../raw`.
    let raw_prefix_uri = format!("s3://{TEST_BUCKET}/{prefix}/raw");
    let ctrl_pq = control.clone();
    let creds_for_pq = direct_creds.clone();
    let pq_resp1 = spawn_with_test_context(move || {
        ctrl_pq
            .catalog
            .register_parquet_locations("raw_prefix", vec![raw_prefix_uri], creds_for_pq)
            .unwrap();
        ctrl_pq
            .execute_sql("SELECT COUNT(*), SUM(val) FROM raw_prefix", Some(10))
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(pq_resp1.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(pq_resp1.rows, vec![vec![json!(2), json!(42)]]);

    // Upload a second Parquet file under the same prefix and verify refresh_source discovers it!
    s3_state
        .objects
        .write()
        .unwrap()
        .insert(format!("{prefix}/raw/direct2.parquet"), pq_bytes.clone());
    let ctrl_pq2 = control.clone();
    let pq_resp2 = spawn_with_test_context(move || {
        ctrl_pq2
            .execute_sql("SELECT COUNT(*), SUM(val) FROM raw_prefix", Some(10))
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(pq_resp2.rows, vec![vec![json!(4), json!(84)]]);

    // 9. Remote Sink (`INSERT INTO`) and Compaction guards must reject cleanly without touching
    //    cwd.
    let ctrl_guard = control.clone();
    let meta_uri_for_guard = meta_uri.clone();
    let creds_for_guard = direct_creds.clone();
    let (insert_err, compact_err) = spawn_with_test_context(move || {
        let ins_err = ctrl_guard
            .execute_sql("INSERT INTO orders VALUES (99, 'us', 1)", Some(10))
            .unwrap_err();
        ctrl_guard
            .catalog
            .register_iceberg_location(
                "remote_ice_direct",
                &meta_uri_for_guard,
                None,
                creds_for_guard,
            )
            .unwrap();
        let cmp_err = ctrl_guard
            .execute_sql("OPTIMIZE TABLE remote_ice_direct", Some(1))
            .unwrap_err();
        (ins_err, cmp_err)
    })
    .await
    .unwrap();
    // This catalog omits the table metadata that a commit has to build on.
    assert_eq!(insert_err.code, ErrorCode::DataCorruption);
    assert_eq!(compact_err.code, ErrorCode::InvalidSql);
    assert!(
        !std::path::Path::new("s3:").exists(),
        "Remote sink/compaction guard must never create local ./s3: directories"
    );

    // 10. Custom S3 endpoint `cache_namespace` isolation on the SAME process-wide `cache2`: Two
    //     distinct mock S3 endpoints serving DIFFERENT Parquet data at the IDENTICAL URI with an
    //     IDENTICAL forced ETag must NOT collide in `cache2`!
    let pq2_tmp = std::env::temp_dir().join(format!(
        "goose_s3_pq_ep2_{}.parquet",
        goose_io::new_run_id()
    ));
    let pq2_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let pq2_batch = rows_from_columns(
        &pq2_schema,
        &[
            &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            &[ScalarValue::Int64(500), ScalarValue::Int64(499)],
        ],
    );
    write_parquet_file(&pq2_tmp, &pq2_schema, &[pq2_batch], 1024).unwrap();
    let pq2_bytes = std::fs::read(&pq2_tmp).unwrap();
    std::fs::remove_file(&pq2_tmp).unwrap();

    let shared_key = format!("{prefix}/raw/shared_collision_test.parquet");
    let shared_uri = format!("s3://{TEST_BUCKET}/{shared_key}");
    let ep1_state = Arc::new(
        MockS3Server::new(HashMap::from([(shared_key.clone(), pq_bytes.clone())]))
            .with_forced_etag("\"same-etag-v1\""),
    );
    let ep2_state = Arc::new(
        MockS3Server::new(HashMap::from([(shared_key, pq2_bytes)]))
            .with_forced_etag("\"same-etag-v1\""),
    );
    let (ep1_addr, ep1_shutdown, ep1_handle) = common::mock_s3::start(
        ep1_state,
        TEST_BUCKET,
        Some((EXPECTED_ACCESS_KEY, EXPECTED_SESSION_TOKEN)),
    )
    .await;
    let (ep2_addr, ep2_shutdown, ep2_handle) = common::mock_s3::start(
        ep2_state,
        TEST_BUCKET,
        Some((EXPECTED_ACCESS_KEY, EXPECTED_SESSION_TOKEN)),
    )
    .await;
    let ep1_creds = make_direct_creds(&format!("http://{ep1_addr}"), EXPECTED_SESSION_TOKEN);
    let ep2_creds = make_direct_creds(&format!("http://{ep2_addr}"), EXPECTED_SESSION_TOKEN);
    let shared_sql = format!("SELECT SUM(val) FROM '{shared_uri}'");
    let (sum_ep1, sum_ep2) = spawn_with_test_context(move || {
        let ctx1 = SessionContext::new().with_storage_credentials(ep1_creds);
        let ctx2 = SessionContext::new().with_storage_credentials(ep2_creds);
        let r1 = match ctx1.fork().execute_etl_sql(&shared_sql).unwrap() {
            goose_session::SqlOutput::Rows { batches, .. } => {
                batches[0].compact().get_row(0)[0].clone()
            }
            other => panic!("Unexpected output: {other:?}"),
        };
        let r2 = match ctx2.fork().execute_etl_sql(&shared_sql).unwrap() {
            goose_session::SqlOutput::Rows { batches, .. } => {
                batches[0].compact().get_row(0)[0].clone()
            }
            other => panic!("Unexpected output: {other:?}"),
        };
        (r1, r2)
    })
    .await
    .unwrap();
    assert_eq!(sum_ep1, ScalarValue::Int64(42));
    assert_eq!(sum_ep2, ScalarValue::Int64(999));

    // Teardown
    worker.stop();
    ep1_shutdown.request_shutdown();
    ep2_shutdown.request_shutdown();
    s3_shutdown.request_shutdown();
    let _ = ep1_handle.await;
    let _ = ep2_handle.await;
    let _ = s3_handle.await;
    close_process_cache().await.unwrap();
    let _ = std::fs::remove_dir_all(&cache_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_cache_counts_parquet_and_iceberg_source_reads_seen_by_s1() {
    goose_ir::GlobalContext::builder_from_host()
        .build()
        .scope(check_remote_origin_counters())
        .await;
}

async fn check_remote_origin_counters() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(2), ScalarValue::Int64(40)]]);
    write_parquet_file(&dir.path().join("input.parquet"), &schema, &[batch], 1024).unwrap();
    let table = dir.path().join("orders");
    let metadata_path = goose_lakehouse::IcebergTableWriter::create_empty_table_location(
        table.to_str().unwrap(),
        &schema,
        &[],
        2,
        false,
        &Default::default(),
    )
    .unwrap();
    let metadata_bytes = std::fs::metadata(&metadata_path).unwrap().len();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let stats = Arc::new(s1::Stats::new());
    let service = tokio::spawn(s1::serve(
        s1::Config {
            root: dir.path().to_path_buf(),
            bucket: "fixture".into(),
            faults: s1::ReadFaults::default(),
            min_part_size: 0,
        },
        listener,
        stats.clone(),
    ));
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = CachingObjectStore::open(
        cache_dir.path(),
        &CacheSettings {
            cache_disk_bytes: 32 << 20,
            cache_l1_bytes: 4 << 20,
            cache_memory_bytes: 96 << 20,
            ..Default::default()
        },
        Arc::new(LocalFileStore::default()),
    )
    .await
    .unwrap();
    install_process_cache(Arc::new(cache)).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_global_context(goose_ir::GlobalContext::current());
    let workspace = common::workspace(&format!(
        r#"[auth.fixture]
type="s3"
scope="s3://fixture/"
access_key_id.literal="test"
secret_access_key.literal="test"
endpoint="http://{endpoint}"
region="us-east-1"
url_style="path""#
    ));
    control.reload_workspace(None, Some(&workspace)).unwrap();
    let counters = |prefix: &str| {
        let cache = control.cache_stats();
        let process = &cache["coordinator"];
        let service = stats.snapshot(Some(prefix));
        let totals = |key: &str| {
            ["get", "range"]
                .iter()
                .map(|kind| {
                    service["by_request_type"][*kind][key]
                        .as_u64()
                        .unwrap_or_default()
                })
                .sum::<u64>()
        };
        (
            (
                process["inner_get_requests"].as_u64().unwrap(),
                process["inner_bytes_transferred"].as_u64().unwrap(),
            ),
            (totals("requests"), totals("body_bytes")),
        )
    };
    let delta = |a: (u64, u64), b: (u64, u64)| (b.0 - a.0, b.1 - a.1);
    for (first, sql) in [
        (
            true,
            "SELECT SUM(k) FROM read_parquet('s3://fixture/input.parquet')",
        ),
        (
            false,
            "SELECT SUM(k) AS again FROM read_parquet('s3://fixture/input.parquet')",
        ),
    ] {
        let before = counters("input.parquet");
        let ctrl = control.session_overlay();
        let result = spawn_with_test_context(move || ctrl.execute_sql(sql, Some(1)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.rows, vec![vec![json!(42)]]);
        let after = counters("input.parquet");
        let sent = delta(before.1, after.1);
        assert_eq!(delta(before.0, after.0), sent);
        if first {
            assert!(sent.0 > 0 && sent.1 > 0);
        }
    }
    let before = counters("orders/metadata/");
    spawn_with_test_context(move || {
        let creds = StorageCredentials::from_properties(
            "s3://fixture/orders".to_owned(),
            HashMap::from([
                ("s3.endpoint".into(), format!("http://{endpoint}")),
                ("s3.access-key-id".into(), "test".into()),
                ("s3.secret-access-key".into(), "test".into()),
                ("s3.region".into(), "us-east-1".into()),
            ]),
        )
        .unwrap();
        let table = goose_lakehouse::IcebergTableSource::open_location(
            "orders",
            "s3://fixture/orders",
            None,
            creds,
        )
        .unwrap();
        assert_eq!(table.current_snapshot_id(), None);
    })
    .await
    .unwrap();
    let after = counters("orders/metadata/");
    assert_eq!(delta(before.1, after.1), (1, metadata_bytes));
    assert_eq!(delta(before.0, after.0), (1, metadata_bytes));
    close_process_cache().await.unwrap();
    service.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_s3_iceberg_time_travel_version_timestamp_and_expiry() {
    use std::time::Duration;
    use std::time::UNIX_EPOCH;

    use goose_ir::GlobalContext;
    use goose_lakehouse::iceberg::expire_snapshots_location;
    use goose_session::SqlOutput;

    const BUCKET: &str = "tt-bucket";
    const BASE_TS_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00.000Z
    const TS1_MS: u64 = BASE_TS_MS + 10_000; // 2026-01-01T00:00:10.000Z
    const TS2_MS: u64 = BASE_TS_MS + 20_000; // 2026-01-01T00:00:20.000Z
    const TS3_MS: u64 = BASE_TS_MS + 30_000; // 2026-01-01T00:00:30.000Z

    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, server_handle) = common::mock_s3::start(state, BUCKET, None).await;

    let result = tokio::task::spawn_blocking(move || {
        let mut cfg = HashMap::new();
        cfg.insert("s3.endpoint".into(), format!("http://{addr}"));
        cfg.insert("s3.region".into(), "us-east-1".into());
        cfg.insert("s3.access-key-id".into(), "tt-access-key".into());
        cfg.insert("s3.secret-access-key".into(), "tt-secret-key".into());
        cfg.insert("s3.path-style-access".into(), "true".into());
        let creds = StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap();
        let uri = format!("s3://{BUCKET}/tt/events");

        let fixed_ctx = |ts_ms: u64| {
            let global = GlobalContext::builder_from_host()
                .fixed_time(UNIX_EPOCH + Duration::from_millis(ts_ms))
                .build();
            let mut c = SessionContext::new().with_global_context(global);
            c.set_storage_credentials(creds.clone());
            c
        };

        let query_pairs = |ctx: &mut SessionContext, sql: &str| -> Vec<(i64, i64)> {
            let SqlOutput::Rows { batches, .. } = ctx
                .execute_etl_sql(sql)
                .unwrap_or_else(|e| panic!("query failed:\nSQL: {sql}\nERR: {e}"))
            else {
                panic!("expected query rows for {sql}");
            };
            let mut rows = Vec::new();
            for batch in batches {
                let c0 = batch.column(0);
                let c1 = batch.column(1);
                for row in 0..batch.num_rows {
                    let ScalarValue::Int64(a) = c0.get_scalar(row) else {
                        panic!("expected Int64 col 0 in {sql}");
                    };
                    let ScalarValue::Int64(b) = c1.get_scalar(row) else {
                        panic!("expected Int64 col 1 in {sql}");
                    };
                    rows.push((a, b));
                }
            }
            rows.sort_unstable();
            rows
        };

        // S1 @ TS1_MS: {(1, 10)}
        fixed_ctx(TS1_MS)
            .execute_etl_sql(&format!(
                "COPY (SELECT 1::BIGINT AS id, 10::BIGINT AS val) \
                 TO '{uri}' WITH (FORMAT ICEBERG, OVERWRITE TRUE)"
            ))
            .unwrap();
        let s1 = goose_lakehouse::IcebergTableSource::open_location("m1", &uri, None, creds.clone())
            .unwrap()
            .current_snapshot_id()
            .unwrap();

        // S2 @ TS2_MS: {(1, 10), (2, 20)}
        {
            let mut c2 = fixed_ctx(TS2_MS);
            c2.register_iceberg_location("remote_events", &uri, None, creds.clone())
                .unwrap();
            c2.execute_etl_sql("INSERT INTO remote_events SELECT 2::BIGINT AS id, 20::BIGINT AS val")
                .unwrap();
        }
        let s2 = goose_lakehouse::IcebergTableSource::open_location("m2", &uri, None, creds.clone())
            .unwrap()
            .current_snapshot_id()
            .unwrap();
        assert_ne!(s2, s1);

        // S3 @ TS3_MS: {(1, 10), (2, 20), (3, 30)}
        {
            let mut c3 = fixed_ctx(TS3_MS);
            c3.register_iceberg_location("remote_events", &uri, None, creds.clone())
                .unwrap();
            c3.execute_etl_sql("INSERT INTO remote_events SELECT 3::BIGINT AS id, 30::BIGINT AS val")
                .unwrap();
        }
        let s3 = goose_lakehouse::IcebergTableSource::open_location("m3", &uri, None, creds.clone())
            .unwrap()
            .current_snapshot_id()
            .unwrap();
        assert_ne!(s3, s2);

        let mut ctx = fixed_ctx(TS3_MS + 60_000);
        ctx.register_iceberg_location("remote_events", &uri, None, creds.clone())
            .unwrap();

        // Named remote table + read_iceberg('s3://...') across VERSION & TIMESTAMP boundaries.
        assert_eq!(
            query_pairs(
                &mut ctx,
                &format!("SELECT id, val FROM remote_events AT (VERSION => {s1})")
            ),
            vec![(1, 10)]
        );
        assert_eq!(
            query_pairs(
                &mut ctx,
                "SELECT id, val FROM remote_events AT (TIMESTAMP => '2026-01-01T00:00:10.000Z')"
            ),
            vec![(1, 10)]
        );
        assert_eq!(
            query_pairs(
                &mut ctx,
                "SELECT id, val FROM remote_events AT (TIMESTAMP => '2026-01-01T00:00:25.000Z')"
            ),
            vec![(1, 10), (2, 20)]
        );
        assert_eq!(
            query_pairs(
                &mut ctx,
                &format!(
                    "SELECT id, val FROM read_iceberg('{uri}') AT (TIMESTAMP => TIMESTAMP '2026-01-01 00:00:20')"
                )
            ),
            vec![(1, 10), (2, 20)]
        );
        assert_eq!(
            query_pairs(
                &mut ctx,
                &format!("SELECT id, val FROM read_iceberg('{uri}') AT (VERSION => {s3})")
            ),
            vec![(1, 10), (2, 20), (3, 30)]
        );
        assert_eq!(
            ctx.execute_etl_sql(
                "SELECT * FROM remote_events AT (TIMESTAMP => '2026-01-01T00:00:09.999Z')"
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSql
        );

        // Expire S1 & S2 on remote S3 (retain only S3), refresh registration, and verify fail-closed.
        let report = expire_snapshots_location(
            &uri,
            1,
            Some(TS3_MS as i64),
            &creds,
            &goose_ir::WriteOriginWire::Adhoc,
        )
        .unwrap();
        assert_eq!(report.snapshots_expired, 2);
        ctx.register_iceberg_location("remote_events", &uri, None, creds)
            .unwrap();

        assert!(
            ctx.execute_etl_sql(&format!(
                "SELECT * FROM remote_events AT (VERSION => {s1})"
            ))
            .is_err()
        );
        assert!(
            ctx.execute_etl_sql(
                "SELECT * FROM remote_events AT (TIMESTAMP => '2026-01-01T00:00:15Z')"
            )
            .is_err()
        );
        assert!(
            ctx.execute_etl_sql(&format!(
                "SELECT * FROM read_iceberg('{uri}') AT (TIMESTAMP => '2026-01-01T00:00:20Z')"
            ))
            .is_err()
        );
        assert_eq!(
            query_pairs(
                &mut ctx,
                "SELECT id, val FROM remote_events AT (TIMESTAMP => '2026-01-01T00:00:30Z')"
            ),
            vec![(1, 10), (2, 20), (3, 30)]
        );
    })
    .await;

    shutdown.request_shutdown();
    let _ = server_handle.await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_s3_iceberg_metadata_tables_and_maintenance_receipts() {
    use std::time::Duration;
    use std::time::UNIX_EPOCH;

    use goose_ir::GlobalContext;
    use goose_lakehouse::iceberg::expire_snapshots_location;
    use goose_session::SqlOutput;

    const BUCKET: &str = "meta-bucket";
    const BASE_TS_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00.000Z

    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, server_handle) = common::mock_s3::start(state, BUCKET, None).await;

    let result = tokio::task::spawn_blocking(move || {
        let mut cfg = HashMap::new();
        cfg.insert("s3.endpoint".into(), format!("http://{addr}"));
        cfg.insert("s3.region".into(), "us-east-1".into());
        cfg.insert("s3.access-key-id".into(), "meta-ak".into());
        cfg.insert("s3.secret-access-key".into(), "meta-sk".into());
        cfg.insert("s3.path-style-access".into(), "true".into());
        let creds = StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap();
        let uri = format!("s3://{BUCKET}/warehouse/sales");

        let fixed_ctx = |ts_ms: u64| {
            let global = GlobalContext::builder_from_host()
                .fixed_time(UNIX_EPOCH + Duration::from_millis(ts_ms))
                .build();
            let mut c = SessionContext::new().with_global_context(global);
            c.set_storage_credentials(creds.clone());
            c
        };

        let single_i64 = |ctx: &mut SessionContext, sql: &str| -> i64 {
            let SqlOutput::Rows { batches, .. } = ctx
                .execute_etl_sql(sql)
                .unwrap_or_else(|e| panic!("query failed:\nSQL: {sql}\nERR: {e}"))
            else {
                panic!("expected rows from {sql}");
            };
            let mut vals = Vec::new();
            for batch in batches {
                for r in 0..batch.num_rows {
                    match batch.column(0).get_scalar(r) {
                        ScalarValue::Int64(v) => vals.push(v),
                        ScalarValue::Int32(v) => vals.push(i64::from(v)),
                        ScalarValue::Decimal128(v, _, 0) => vals.push(v as i64),
                        other => panic!("expected integer from {sql}, got {other:?}"),
                    }
                }
            }
            assert_eq!(vals.len(), 1, "expected 1 row from {sql}, got {vals:?}");
            vals[0]
        };

        // Write 3 partitioned snapshots to remote S3.
        fixed_ctx(BASE_TS_MS + 10_000)
            .execute_etl_sql(&format!(
                "COPY (SELECT 1::BIGINT AS id, 'us' AS region, 10::BIGINT AS val \
                       UNION ALL SELECT 2::BIGINT, 'eu', 20::BIGINT) \
                 TO '{uri}' WITH (FORMAT ICEBERG, OVERWRITE TRUE, PARTITION_BY (region))"
            ))
            .unwrap();
        {
            let mut c2 = fixed_ctx(BASE_TS_MS + 20_000);
            c2.register_iceberg_location("remote_sales", &uri, None, creds.clone())
                .unwrap();
            c2.execute_etl_sql(
                "INSERT INTO remote_sales SELECT 3::BIGINT AS id, 'us' AS region, 30::BIGINT AS val",
            )
            .unwrap();
        }
        {
            let mut c3 = fixed_ctx(BASE_TS_MS + 30_000);
            c3.register_iceberg_location("remote_sales", &uri, None, creds.clone())
                .unwrap();
            c3.execute_etl_sql(
                "INSERT INTO remote_sales SELECT 4::BIGINT AS id, 'eu' AS region, 40::BIGINT AS val",
            )
            .unwrap();
        }

        let mut ctx = fixed_ctx(BASE_TS_MS + 60_000);
        ctx.register_iceberg_location("remote_sales", &uri, None, creds.clone())
            .unwrap();

        // Verify all 5 metadata tables over remote S3.
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('remote_sales')"),
            3
        );
        assert_eq!(
            single_i64(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_history('remote_sales') WHERE is_current_ancestor"
            ),
            3
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('remote_sales')"),
            4
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT SUM(record_count) FROM iceberg_files('remote_sales')"),
            4
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_manifests('remote_sales')"),
            3
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_partitions('remote_sales')"),
            2
        );
        assert_eq!(
            single_i64(
                &mut ctx,
                "SELECT SUM(file_count) FROM iceberg_partitions('remote_sales')"
            ),
            4
        );

        // Expire older snapshots on remote S3 and verify metadata tables reflect the receipt.
        let report = expire_snapshots_location(
            &uri,
            1,
            Some((BASE_TS_MS + 30_000) as i64),
            &creds,
            &goose_ir::WriteOriginWire::Adhoc,
        )
        .unwrap();
        assert_eq!(report.snapshots_expired, 2);
        ctx.register_iceberg_location("remote_sales", &uri, None, creds)
            .unwrap();

        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('remote_sales')"),
            1
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_history('remote_sales')"),
            1
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('remote_sales')"),
            4
        );
        assert_eq!(
            single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_partitions('remote_sales')"),
            2
        );
    })
    .await;

    shutdown.request_shutdown();
    let _ = server_handle.await;
    result.unwrap();
}
