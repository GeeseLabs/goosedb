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

//! Distributed URI scans, snapshot time travel, and JSONL/CSV sinks.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::RoutingMode;
use goose_io::AdaptiveEncoderConfig;
use goose_io::AdaptiveParquetWriter;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::Comparison;
use goose_test_utils::ResultPolicy;
use goose_test_utils::comparison::compare_batches;
use goose_test_utils::comparison::compare_schemas;
use serde_json::Value;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::batch_from_columns;

const BUCKET: &str = "zero-catalog-bucket";
const AK: &str = "zero-catalog-test-ak";
const SK: &str = "zero-catalog-test-sk";

fn s3_creds(s3_addr: SocketAddr) -> StorageCredentials {
    let mut cfg = HashMap::new();
    cfg.insert("s3.endpoint".into(), format!("http://{s3_addr}"));
    cfg.insert("s3.region".into(), "us-east-1".into());
    cfg.insert("s3.access-key-id".into(), AK.into());
    cfg.insert("s3.secret-access-key".into(), SK.into());
    cfg.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap()
}

fn encode_events_parquet(ids: &[i64], amounts: &[i64]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let batch = batch_from_columns(
        &schema,
        &[
            &ids.iter()
                .map(|&v| ScalarValue::Int64(v))
                .collect::<Vec<_>>(),
            &amounts
                .iter()
                .map(|&v| ScalarValue::Int64(v))
                .collect::<Vec<_>>(),
        ],
        ids.len(),
    );
    let mut w =
        AdaptiveParquetWriter::new_in_memory(&schema, AdaptiveEncoderConfig::default(), None)
            .unwrap();
    w.write_batch(&batch).unwrap();
    w.finish_to_vec().unwrap().0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_hive_partition_value() {
    let objects = HashMap::from([(
        "cities/city=New%20York/part.parquet".into(),
        encode_events_parquet(&[1], &[1]),
    )]);
    let (addr, shutdown, handle) =
        common::mock_s3::start(Arc::new(MockS3Server::new(objects)), BUCKET, None).await;
    let rows = tokio::task::spawn_blocking(move || {
        let mut ctx =
            goose_dataframe::SessionContext::new().with_storage_credentials(s3_creds(addr));
        let sql = format!("SELECT city FROM 's3://{BUCKET}/cities/city=*/*.parquet'");
        let goose_dataframe::internal::SqlOutput::Rows { batches, .. } =
            ctx.execute_etl_sql(&sql).unwrap()
        else {
            panic!("expected rows")
        };
        crate::parquet_fixture::collect_rows(&batches)
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("New York".into())]]);
}

fn encode_trajectories_parquet(rows: &[(i64, &str, f64, &str, &str)]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("model", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
        Field::new("note", DataType::Utf8, false),
        Field::new("payload_json", DataType::Utf8, false),
    ]));
    let n = rows.len();
    let batch = batch_from_columns(
        &schema,
        &[
            &rows
                .iter()
                .map(|r| ScalarValue::Int64(r.0))
                .collect::<Vec<_>>(),
            &rows
                .iter()
                .map(|r| ScalarValue::Utf8(r.1.to_owned()))
                .collect::<Vec<_>>(),
            &rows
                .iter()
                .map(|r| ScalarValue::Float64(r.2))
                .collect::<Vec<_>>(),
            &rows
                .iter()
                .map(|r| ScalarValue::Utf8(r.3.to_owned()))
                .collect::<Vec<_>>(),
            &rows
                .iter()
                .map(|r| ScalarValue::Utf8(r.4.to_owned()))
                .collect::<Vec<_>>(),
        ],
        n,
    );
    let mut w =
        AdaptiveParquetWriter::new_in_memory(&schema, AdaptiveEncoderConfig::default(), None)
            .unwrap();
    w.write_batch(&batch).unwrap();
    w.finish_to_vec().unwrap().0
}

async fn run_sql(
    control: &ControlPlane,
    sql: impl Into<String>,
) -> goose_control::QueryExecutionResponse {
    let ctrl = control.clone();
    let sql = sql.into();
    tokio::task::spawn_blocking(move || ctrl.execute_sql(&sql, Some(100)))
        .await
        .expect("spawn_blocking join")
        .expect("execute_sql")
}

fn spawn_two_workers(control: &ControlPlane, prefix: &str) -> Vec<goose_exec::WorkerNode> {
    (0..2)
        .map(|i| crate::common::registered_worker(control, &format!("{prefix}-{i}"), None))
        .collect()
}

/// Position of `std` in the SUMMARIZE result.
const SUMMARIZE_STD_COLUMN: usize = 6;

/// SUMMARIZE `std` is a STDDEV_SAMP whose partial moments merge across workers and drivers in
/// an arbitrary order. Enumerating every split and merge order of the five-row `id` and `amount`
/// columns gives results at most two ULPs apart. Every other column is exact.
const SUMMARIZE_STD: Comparison = Comparison::Ulp {
    max: 2,
    justification: "STDDEV_SAMP partial moments merge across workers and drivers in arbitrary \
                    order; every order over these five rows lies within two ULPs",
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn builtin_sample_queries_run_on_workers_without_table_registration() {
    let local = ControlPlane::new(ControlPlaneConfig::default());
    let distributed = ControlPlane::new(ControlPlaneConfig {
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    });
    let workers = spawn_two_workers(&distributed, "sample");
    for sql in [
        "SELECT COUNT(*) FROM sample.tpch.lineitem",
        "CALL sample_query('tpch', 6)",
    ] {
        let result = run_sql(&distributed, sql).await;
        assert_eq!(result.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(result.rows, run_sql(&local, sql).await.rows);
    }
    let catalog = distributed.catalog_view();
    assert!(
        !catalog
            .tables
            .iter()
            .any(|table| table.name.starts_with("sample."))
    );
    assert!(
        distributed
            .execute_sql("OPTIMIZE TABLE sample.tpch.lineitem", None)
            .is_err()
    );
    for mut worker in workers {
        worker.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_catalog_distributed_uri_and_table_functions_e2e() {
    let mut objects = HashMap::new();
    objects.insert(
        "events/part_0.parquet".into(),
        encode_events_parquet(&[1, 2, 3], &[10, 20, 30]),
    );
    objects.insert(
        "events/part_1.parquet".into(),
        encode_events_parquet(&[4, 5], &[40, 50]),
    );
    objects.insert(
        "traces/part_0.jsonl".into(),
        b"{\"id\":1,\"model\":\"gpt-5\",\"tokens\":120}\n{\"id\":2,\"model\":\"claude\",\"tokens\":80}\n"
            .to_vec(),
    );
    objects.insert(
        "traces/part_1.jsonl".into(),
        b"{\"id\":3,\"model\":\"gpt-5\",\"tokens\":200}\n".to_vec(),
    );
    objects.insert(
        "metrics/part_0.csv".into(),
        b"id,score\n1,10\n2,25\n3,15\n".to_vec(),
    );
    objects.insert(
        "hive_logs/region=us/a.parquet".into(),
        encode_events_parquet(&[10, 11], &[100, 200]),
    );
    objects.insert(
        "hive_logs/region=eu/b.parquet".into(),
        encode_events_parquet(&[20], &[999]),
    );

    objects.insert(
        "options/rows.csv".into(),
        b"1;10\n2;NA\n3;30;extra\n4;&=%\n".to_vec(),
    );
    objects.insert(
        "arrays/part_0.jsonl".into(),
        br#"{"id":1,"tags":[4,5]}
{"id":2,"tags":[]}
"#
        .to_vec(),
    );
    objects.insert(
        "arrays/part_1.jsonl".into(),
        br#"{"id":3,"tags":[6]}
"#
        .to_vec(),
    );
    objects.insert(
        "compressed/events.csv.gz".into(),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/events.csv.gz"
        ))
        .to_vec(),
    );
    objects.insert(
        "compressed/traces.jsonl.zst".into(),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/traces.jsonl.zst"
        ))
        .to_vec(),
    );
    let s3_state = Arc::new(MockS3Server::new(objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let local = ControlPlane::new(ControlPlaneConfig {
        scale_out_threshold_bytes: u64::MAX,
        default_storage_credentials: creds.clone(),
        ..Default::default()
    });
    // ControlPlane with ZERO registered tables and scale_out_threshold_bytes = 0.
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 32,
        default_storage_credentials: creds,
        ..Default::default()
    });
    assert!(control.catalog.list_tables().is_empty());

    let workers = spawn_two_workers(&control, "zerocat");

    // 1. Direct URI glob scan (Parquet) -> DistributedCluster with 0 catalog entries.
    let resp = run_sql(
        &control,
        format!(
            "SELECT count(*) AS cnt, sum(amount) AS total FROM 's3://{BUCKET}/events/*.parquet'"
        ),
    )
    .await;
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp.rows, vec![vec![json!(5), json!(150)]]);

    let sql = format!(
        "SELECT APPROX_COUNT_DISTINCT(amount), ARG_MAX(id, amount), ARG_MIN(id, amount),
                STRING_AGG(CAST(amount - amount AS VARCHAR), '-') FILTER (WHERE amount >= 40),
                TO_JSON(ARRAY_AGG(NULL) FILTER (WHERE amount >= 40)),
                COUNT(*) FILTER (WHERE amount >= 40), BOOL_AND(amount > 0)
         FROM read_parquet('s3://{BUCKET}/events/*.parquet')"
    );
    let distributed = run_sql(&control, sql.clone()).await;
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    let expected = vec![vec![
        json!(5),
        json!(5),
        json!(1),
        json!("0-0"),
        json!("[null,null]"),
        json!(2),
        json!(true),
    ]];
    assert_eq!(distributed.rows, expected);
    assert_eq!(run_sql(&local, sql).await.rows, expected);

    let sql = format!(
        "SELECT MEDIAN(amount), PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY amount) FILTER (WHERE id >= 2)
         FROM read_parquet('s3://{BUCKET}/events/*.parquet')"
    );
    let distributed = run_sql(&control, sql).await;
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(distributed.rows, vec![vec![json!(30.0), json!(27.5)]]);

    let windows = run_sql(
        &control,
        format!(
            "SELECT id, LAG(amount, 1, 0) OVER (ORDER BY id),
                COUNT(*) FILTER (WHERE amount >= 30) OVER (ORDER BY id ROWS 1 PRECEDING)
         FROM read_parquet('s3://{BUCKET}/events/*.parquet') ORDER BY id"
        ),
    )
    .await;
    assert_eq!(windows.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        windows.rows,
        vec![
            vec![json!(1), json!(0), json!(0)],
            vec![json!(2), json!(10), json!(0)],
            vec![json!(3), json!(20), json!(1)],
            vec![json!(4), json!(30), json!(2)],
            vec![json!(5), json!(40), json!(2)],
        ]
    );

    let sql = format!(
        "SELECT e.id, CAST(u.tag AS BIGINT)
         FROM read_ndjson('s3://{BUCKET}/arrays/*.jsonl') AS e, UNNEST(e.tags) AS u(tag)
         ORDER BY e.id, 2"
    );
    let distributed = run_sql(&control, &sql).await;
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    let expected = vec![
        vec![json!(1), json!(4)],
        vec![json!(1), json!(5)],
        vec![json!(3), json!(6)],
    ];
    assert_eq!(distributed.rows, expected);
    assert_eq!(run_sql(&local, &sql).await.rows, expected);

    // 2. read_parquet() table function with alias -> DistributedCluster.
    let resp = run_sql(
        &control,
        format!(
            "SELECT count(*) AS cnt, sum(e.amount) AS total FROM read_parquet('s3://{BUCKET}/events/*.parquet') AS e WHERE e.id >= 3"
        ),
    )
    .await;
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp.rows, vec![vec![json!(3), json!(120)]]);

    // 3. read_ndjson() table function -> DistributedCluster across multi-file JSONL.
    let resp = run_sql(
        &control,
        format!(
            "SELECT model, count(*) AS cnt, sum(tokens) AS toks FROM read_ndjson('s3://{BUCKET}/traces/*.jsonl') GROUP BY model ORDER BY model"
        ),
    )
    .await;
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        resp.rows,
        vec![
            vec![json!("claude"), json!(1), json!(80)],
            vec![json!("gpt-5"), json!(2), json!(320)],
        ]
    );

    // 4. read_csv() table function -> DistributedCluster.
    let resp = run_sql(
        &control,
        format!(
            "SELECT count(*) AS cnt, sum(score) AS total FROM read_csv('s3://{BUCKET}/metrics/part_0.csv')"
        ),
    )
    .await;
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp.rows, vec![vec![json!(3), json!(50)]]);

    let csv = format!(
        "read_csv('s3://{BUCKET}/options/rows.csv', delimiter=';', header=>false, nullstr=['NA','&=%'], ignore_errors=true)"
    );
    let sql = format!("SELECT column0, column1 FROM {csv} ORDER BY column0");
    for engine in [&local, &control] {
        let resp = run_sql(engine, &sql).await;
        if std::ptr::eq(engine, &control) {
            assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
        }
        assert_eq!(
            resp.rows,
            vec![
                vec![json!(1), json!(10)],
                vec![json!(2), json!(null)],
                vec![json!(4), json!(null)]
            ]
        );
        let strict = sql.replace("ignore_errors=true", "ignore_errors=false");
        let ctrl = engine.clone();
        let err = tokio::task::spawn_blocking(move || ctrl.execute_sql(&strict, Some(100)))
            .await
            .unwrap()
            .unwrap_err();
        assert!(format!("{err:?}").contains("3 columns"), "{err:?}");
    }

    for (kind, path, expected_cols) in [
        ("read_parquet", "events/part_0.parquet", 2),
        ("read_csv", "metrics/part_0.csv", 2),
    ] {
        let uri = format!("s3://{BUCKET}/{path}");
        let hidden = run_sql(
            &control,
            format!("SELECT * FROM {kind}('{uri}', filename=false)"),
        )
        .await;
        assert_eq!(hidden.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(hidden.schema.len(), expected_cols);
        let visible = run_sql(
            &control,
            format!("SELECT s.* FROM {kind}('{uri}', filename=true) s"),
        )
        .await;
        assert_eq!(visible.schema.len(), expected_cols + 1);
        assert_eq!(visible.rows[0].last(), Some(&json!(uri)));
    }
    for source in [
        format!("read_parquet('s3://{BUCKET}/events/part_0.parquet')"),
        format!("read_csv('s3://{BUCKET}/metrics/part_0.csv', filename=false)"),
    ] {
        let sql = format!("SELECT *, filename FROM {source} ORDER BY id");
        let distributed = run_sql(&control, &sql).await;
        let embedded = run_sql(&local, &sql).await;
        assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(distributed.schema.fields.last().unwrap().name, "filename");
        assert_eq!(distributed.rows, embedded.rows);
    }
    let uri = format!("s3://{BUCKET}/events/part_1.parquet");
    let sql = format!(
        "SELECT e.filename, id FROM read_parquet('s3://{BUCKET}/events/*.parquet') e WHERE e.filename = '{uri}' ORDER BY id"
    );
    assert_eq!(
        run_sql(&control, &sql).await.rows,
        run_sql(&local, &sql).await.rows
    );
    s3_state.clear_get_log();
    let selected = run_sql(&control, &sql).await;
    assert_eq!(selected.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        selected.rows,
        vec![vec![json!(uri), json!(4)], vec![json!(uri), json!(5)]]
    );
    let gets = s3_state.recorded_gets();
    assert!(
        !gets.iter().any(|key| key.contains("events/part_0.parquet")),
        "{gets:?}"
    );

    for (sql, expected) in [
        (
            format!("SELECT SUM(amount) FROM read_csv('s3://{BUCKET}/compressed/*.csv.gz')"),
            vec![vec![json!(30)]],
        ),
        (
            format!("SELECT SUM(tokens) FROM read_ndjson('s3://{BUCKET}/compressed/*.jsonl.zst')"),
            vec![vec![json!(200)]],
        ),
    ] {
        let result = run_sql(&control, &sql).await;
        assert_eq!(
            result.routing_mode,
            RoutingMode::DistributedCluster,
            "{sql}"
        );
        assert_eq!(result.rows, expected, "{sql}");
        assert_eq!(run_sql(&local, &sql).await.rows, expected, "{sql}");
    }

    let events = format!("read_parquet('s3://{BUCKET}/events/*.parquet')");
    for sql in [
        format!("SUMMARIZE {events}"),
        format!(
            "SELECT l.id, r.amount FROM {events} l LEFT ASOF JOIN {events} r ON l.id > r.id ORDER BY l.id"
        ),
        format!(
            "SELECT l.id, r.n FROM {events} l, LATERAL (SELECT COUNT(*) AS n FROM {events} r WHERE r.id=l.id+1) r ORDER BY l.id"
        ),
        format!("PIVOT {events} ON (id % 2) IN (0,1) USING SUM(amount)"),
        format!("PIVOT {events} ON (id % 2) USING SUM(amount)"),
        format!("UNPIVOT {events} ON id,amount INTO NAME field VALUE measure"),
    ] {
        let distributed = run_sql(&control, &sql).await;
        let standalone = run_sql(&local, &sql).await;
        assert_eq!(
            distributed.routing_mode,
            RoutingMode::DistributedCluster,
            "{sql}"
        );
        assert!(!distributed.rows.is_empty(), "{sql}");
        // Only the standard deviation depends on floating-point reduction order.
        let policy = if sql.starts_with("SUMMARIZE") {
            ResultPolicy::unordered().with_column(SUMMARIZE_STD_COLUMN, SUMMARIZE_STD)
        } else if sql.contains("ORDER BY") {
            ResultPolicy::ordered()
        } else {
            ResultPolicy::unordered()
        };
        if let Err(err) = compare_schemas(&standalone.schema, &distributed.schema)
            .and_then(|()| compare_batches(&standalone.batches, &distributed.batches, &policy))
        {
            panic!("{sql}: {err}");
        }
    }

    // 5. Directory auto-detection + Hive partition pruning -> DistributedCluster.
    let resp = run_sql(
        &control,
        format!(
            "SELECT region, sum(amount) AS total FROM 's3://{BUCKET}/hive_logs' WHERE region = 'us' GROUP BY region"
        ),
    )
    .await;
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp.rows, vec![vec![json!("us"), json!(300)]]);

    // Re-running after initial schema discovery must touch ZERO objects in pruned `region=eu`.
    s3_state.clear_get_log();
    let resp2 = run_sql(
        &control,
        format!(
            "SELECT region, sum(amount) AS total FROM 's3://{BUCKET}/hive_logs' WHERE region = 'us' GROUP BY region"
        ),
    )
    .await;
    assert_eq!(resp2.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp2.rows, vec![vec![json!("us"), json!(300)]]);
    let gets = s3_state.recorded_gets();
    assert!(
        !gets.iter().any(|k| k.contains("region=eu")),
        "pruned Hive partition must not be fetched; gets={gets:?}"
    );

    let ice_dir = TestDir::new("goose-iceberg-scan-tt");
    let ice_path = ice_dir.path().join("ice_tbl");
    let ice_loc = ice_path.to_string_lossy().to_string();
    run_sql(
        &control,
        format!("CREATE TABLE ice_t USING ICEBERG LOCATION '{ice_loc}' AS SELECT 1 AS id, 10 AS v"),
    )
    .await;
    let snap0 = control
        .catalog
        .get_table("ice_t")
        .unwrap()
        .snapshot_id
        .unwrap();
    run_sql(&control, "INSERT INTO ice_t SELECT 2 AS id, 20 AS v").await;
    let ice_latest = run_sql(
        &control,
        format!("SELECT count(*), sum(v) FROM iceberg_scan('{ice_loc}')"),
    )
    .await;
    assert_eq!(ice_latest.rows, vec![vec![json!(2), json!(30)]]);
    let ice_tt = run_sql(
        &control,
        format!("SELECT count(*), sum(v) FROM iceberg_scan('{ice_loc}', snapshot_id => {snap0})"),
    )
    .await;
    assert_eq!(ice_tt.rows, vec![vec![json!(1), json!(10)]]);

    let read_ice_tt = run_sql(
        &control,
        format!("SELECT count(*), sum(v) FROM read_iceberg('{ice_loc}', snapshot_id => {snap0})"),
    )
    .await;
    assert_eq!(read_ice_tt.rows, vec![vec![json!(1), json!(10)]]);

    let desc_ice = run_sql(&control, format!("DESCRIBE '{ice_loc}'")).await;
    assert_eq!(
        desc_ice
            .rows
            .iter()
            .map(|r| r[0].clone())
            .collect::<Vec<_>>(),
        vec![json!("id"), json!("v")]
    );

    for mut w in workers {
        w.stop();
    }
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_jsonl_and_csv_sinks_with_native_variant_e2e() {
    let mut objects = HashMap::new();
    objects.insert(
        "raw/part_0.parquet".into(),
        encode_trajectories_parquet(&[
            (
                1,
                "gpt-5",
                0.95,
                "hello, \"world\"",
                r#"{"messages":[{"role":"user","content":"solve x+1=2"}],"ok":true}"#,
            ),
            (
                2,
                "claude",
                0.50,
                "low score",
                r#"{"messages":[{"role":"user","content":"skip"}],"ok":false}"#,
            ),
        ]),
    );
    objects.insert(
        "raw/part_1.parquet".into(),
        encode_trajectories_parquet(&[(
            3,
            "claude",
            0.91,
            "line1\nline2",
            r#"{"messages":[{"role":"assistant","content":"done"}],"steps":3}"#,
        )]),
    );

    let s3_state = Arc::new(MockS3Server::new(objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 32,
        default_storage_credentials: creds,
        ..Default::default()
    });
    let workers = spawn_two_workers(&control, "sinks");

    // 1. Distributed single-file JSONL sink (format auto-inferred from `.jsonl` extension) with a
    //    `Variant` column emitted natively as unescaped nested JSON!
    s3_state.insert("out/clean.jsonl", b"old contents".to_vec());
    let clean_uri = format!("s3a://{BUCKET}/out/clean.jsonl");
    let sink_resp = run_sql(
        &control,
        format!(
            "COPY (SELECT id, model, score, PARSE_JSON(payload_json) AS trajectory \
             FROM read_parquet('s3://{BUCKET}/raw/*.parquet') WHERE score >= 0.8) \
             TO '{clean_uri}'"
        ),
    )
    .await;
    assert_eq!(sink_resp.routing_mode, RoutingMode::DistributedCluster);
    let summary = sink_resp.sink_summary.as_ref().expect("sink summary");
    assert_eq!(summary.rows_written, 2);
    assert_eq!(summary.files_written, 1);
    assert_eq!(
        summary.target_path.to_str().unwrap(),
        format!("s3://{BUCKET}/out/clean.jsonl")
    );

    // Inspect raw JSONL bytes in Mock S3 to prove Variant is NOT double-escaped as a string!
    let raw_jsonl = String::from_utf8(
        s3_state
            .objects
            .read()
            .unwrap()
            .get("out/clean.jsonl")
            .expect("out/clean.jsonl in S3")
            .clone(),
    )
    .unwrap();
    let parsed_lines: Vec<Value> = raw_jsonl
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("valid JSONL line"))
        .collect();
    assert_eq!(parsed_lines.len(), 2);
    for line in &parsed_lines {
        assert!(
            line["trajectory"].is_object(),
            "Variant column must serialize as native JSON object, not string: {line}"
        );
        assert!(
            line["trajectory"]["messages"].is_array(),
            "Nested array inside Variant must be unescaped JSON: {line}"
        );
    }

    // Round-trip back via distributed `read_ndjson()` and extract nested Variant fields!
    let rt_resp = run_sql(
        &control,
        format!(
            "SELECT id, model, CAST(JSON_EXTRACT(trajectory, '$.messages[0].role') AS VARCHAR) AS first_role \
             FROM read_ndjson('{clean_uri}') ORDER BY id"
        ),
    )
    .await;
    assert_eq!(rt_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        rt_resp.rows,
        vec![
            vec![json!(1), json!("gpt-5"), json!("user")],
            vec![json!(3), json!("claude"), json!("assistant")],
        ]
    );

    // 2. Distributed Hive-partitioned JSONL directory sink across workers!
    let shards_uri = format!("s3n://{BUCKET}/out/shards");
    let shard_resp = run_sql(
        &control,
        format!(
            "COPY (SELECT id, model, PARSE_JSON(payload_json) AS trajectory \
             FROM read_parquet('s3://{BUCKET}/raw/*.parquet') WHERE score >= 0.8) \
             TO '{shards_uri}' (FORMAT JSONL, PARTITION_BY (model))"
        ),
    )
    .await;
    assert_eq!(shard_resp.routing_mode, RoutingMode::DistributedCluster);
    let shard_keys: Vec<String> = s3_state
        .objects
        .read()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("out/shards/") && k.ends_with(".jsonl"))
        .cloned()
        .collect();
    assert!(
        shard_keys.iter().any(|k| k.contains("model=gpt-5/"))
            && shard_keys.iter().any(|k| k.contains("model=claude/")),
        "expected partitioned JSONL shards per model; keys={shard_keys:?}"
    );
    let shard_read = run_sql(
        &control,
        format!(
            "SELECT model, count(*) FROM read_ndjson('{shards_uri}') GROUP BY model ORDER BY model"
        ),
    )
    .await;
    assert_eq!(shard_read.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        shard_read.rows,
        vec![
            vec![json!("claude"), json!(1)],
            vec![json!("gpt-5"), json!(1)]
        ]
    );

    // 3. Distributed CSV sink (auto-inferred from `.csv`) with RFC 4180 escaping of commas, quotes,
    //    newlines, and Variant JSON cells, plus lossless `read_csv()` round-trip!
    let csv_uri = format!("s3://{BUCKET}/out/export.csv");
    let csv_sink = run_sql(
        &control,
        format!(
            "COPY (SELECT id, model, note, PARSE_JSON(payload_json) AS trajectory \
             FROM read_parquet('s3://{BUCKET}/raw/*.parquet') WHERE score >= 0.8) \
             TO '{csv_uri}'"
        ),
    )
    .await;
    assert_eq!(csv_sink.routing_mode, RoutingMode::DistributedCluster);
    let raw_csv = String::from_utf8(
        s3_state
            .objects
            .read()
            .unwrap()
            .get("out/export.csv")
            .expect("out/export.csv in S3")
            .clone(),
    )
    .unwrap();
    assert!(raw_csv.starts_with("id,model,note,trajectory\n"));
    assert!(
        raw_csv.contains("\"hello, \"\"world\"\"\""),
        "CSV must RFC-4180 quote commas and escape quotes: {raw_csv}"
    );

    let csv_rt = run_sql(
        &control,
        format!("SELECT id, model, note FROM read_csv('{csv_uri}') ORDER BY id"),
    )
    .await;
    assert_eq!(csv_rt.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        csv_rt.rows,
        vec![
            vec![json!(1), json!("gpt-5"), json!("hello, \"world\"")],
            vec![json!(3), json!("claude"), json!("line1\nline2")],
        ]
    );

    for mut w in workers {
        w.stop();
    }
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}
