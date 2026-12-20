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

//! End-to-end verification suite for the binary `Variant` type, nested JSONL/Parquet SQL queries,
//! distributed `Variant` operators, and Iceberg v3 `VARIANT` round-trips:
//! 1. 8-byte trailer-rooted binary `Variant` layout invariants (narrowing, O(1) array indexing,
//!    sorted deduplicated object keys, canonical `Eq`/`Ord`/`Hash` across numeric widths and key
//!    orders, `#[stacksafe]` 2,000-deep nested JSON, sparse `< 50%` arena repacking, wire codec
//!    validation).
//! 2. Zero-ETL SQL queries over nested `.jsonl` AND nested Parquet (`STRUCT`, `LIST`, `MAP`) files
//!    covering subscript (`v['user']['id']`), arrow (`->` / `->>`), `CAST` / `TRY_CAST`,
//!    `PARSE_JSON` / `TRY_PARSE_JSON` / `TO_JSON`, `VARIANT_GET` / `VARIANT_GET_STR`,
//!    `JSON_EXTRACT` / `JSON_EXTRACT_STRING`, `VARIANT_TYPEOF`, `OBJECT_KEYS`, `ARRAY_LENGTH`,
//!    `IS_NULL_VALUE`, mixed-type JSONL inference, and structured JSON result rendering.
//! 3. Distributed 2-worker `GROUP BY`, `COUNT(DISTINCT)`, `MIN`/`MAX`, `HashJoin`, `ORDER BY`, and
//!    remote S3 Iceberg v3 `CTAS` + metadata verification + readback on `VARIANT` columns.

use std::collections::HashMap;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::RoutingMode;
use goose_exec::ExecutionConfig;
use goose_io::credentials::StorageCredentials;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::worker_fixture::local_worker;

// =============================================================================
const BUCKET: &str = "variant-e2e-bucket";
const AK: &str = "variant-ak";
const SK: &str = "variant-sk";
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_two_worker_variant_groupby_join_order_and_iceberg_v3_ctas_e2e() {
    let dir = std::env::temp_dir().join(format!("goose_variant_dist_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();

    // Seed two local JSONL tables for distributed Variant GROUP BY, HashJoin, ORDER BY, and CTAS.
    let left_path = dir.join("events.jsonl");
    let left_jsonl = concat!(
        r#"{"id": 1, "doc": {"b": 1, "a": 2}, "k": {"org": "acme", "code": 10}, "val": 100}"#,
        "\n",
        r#"{"id": 2, "doc": {"a": 2.0, "b": 1}, "k": {"code": 10.0, "org": "acme"}, "val": 200}"#,
        "\n",
        r#"{"id": 3, "doc": {"a": 1, "b": 9}, "k": {"org": "beta", "code": 20}, "val": 50}"#,
        "\n",
        r#"{"id": 4, "doc": {"a": 1, "b": 9}, "k": {"org": "beta", "code": 20}, "val": 75}"#,
        "\n",
    );
    std::fs::write(&left_path, left_jsonl).unwrap();

    let right_path = dir.join("dim.jsonl");
    let right_jsonl = concat!(
        r#"{"k": {"org": "acme", "code": 10}, "label": "Enterprise"}"#,
        "\n",
        r#"{"k": {"code": 20.0, "org": "beta"}, "label": "Growth"}"#,
        "\n",
    );
    std::fs::write(&right_path, right_jsonl).unwrap();

    let s3_state = Arc::new(MockS3Server::new(Default::default()));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;

    let mut s3_props = HashMap::new();
    s3_props.insert("s3.endpoint".into(), format!("http://{s3_addr}"));
    s3_props.insert("s3.region".into(), "us-east-1".into());
    s3_props.insert("s3.access-key-id".into(), AK.into());
    s3_props.insert("s3.secret-access-key".into(), SK.into());
    s3_props.insert("s3.path-style-access".into(), "true".into());
    let creds = StorageCredentials::from_properties(format!("s3://{BUCKET}"), s3_props).unwrap();

    // Start 2 real distributed WorkerNodes
    let [w1, w2] = std::array::from_fn(|_| local_worker(ExecutionConfig::default()));
    let w1_addr = w1.addr();
    let w2_addr = w2.addr();

    let cp = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        default_storage_credentials: creds.clone(),
        ..Default::default()
    });
    let cp_reg = cp.clone();
    tokio::task::spawn_blocking(move || {
        cp_reg
            .register_worker("worker-1".into(), w1_addr, None, 2)
            .unwrap();
        cp_reg
            .register_worker("worker-2".into(), w2_addr, None, 2)
            .unwrap();
    })
    .await
    .unwrap();

    // Register JSONL tables in catalog
    cp.catalog
        .register_location(
            "events",
            left_path.to_str().unwrap(),
            StorageCredentials::default(),
        )
        .unwrap();
    cp.catalog
        .register_location(
            "dim",
            right_path.to_str().unwrap(),
            StorageCredentials::default(),
        )
        .unwrap();

    // 1. Distributed GROUP BY + COUNT(DISTINCT) + MIN + MAX + ORDER BY on Variant keys Verifies
    //    {"b":1,"a":2} and {"a":2.0,"b":1} hash & group into ONE bucket across 2 workers!
    let cp_q1 = cp.clone();
    let grp_resp = tokio::task::spawn_blocking(move || {
        cp_q1.execute_sql(
            "SELECT \
                TO_JSON(doc) AS doc_json, \
                COUNT(*) AS cnt, \
                SUM(val) AS total_val, \
                COUNT(DISTINCT k) AS distinct_k, \
                TO_JSON(MIN(k)) AS min_k, \
                TO_JSON(MAX(k)) AS max_k \
             FROM events \
             GROUP BY doc \
             ORDER BY doc ASC",
            Some(100),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(grp_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(grp_resp.rows.len(), 2);
    // {"a":1,"b":9} sorts before {"a":2,"b":1}
    assert_eq!(grp_resp.rows[0][0], json!(r#"{"a":1,"b":9}"#));
    assert_eq!(grp_resp.rows[0][1], json!(2));
    assert_eq!(grp_resp.rows[0][2], json!(125));
    assert_eq!(grp_resp.rows[0][3], json!(1));
    assert_eq!(grp_resp.rows[1][0], json!(r#"{"a":2,"b":1}"#));
    assert_eq!(grp_resp.rows[1][1], json!(2));
    assert_eq!(grp_resp.rows[1][2], json!(300));
    assert_eq!(grp_resp.rows[1][3], json!(1));

    // 2. Distributed HashJoin on Variant keys across 2 workers Verifies {"code":10.0,"org":"acme"}
    //    joins with {"org":"acme","code":10}!
    let cp_q2 = cp.clone();
    let join_resp = tokio::task::spawn_blocking(move || {
        cp_q2.execute_sql(
            "SELECT d.label, COUNT(*) AS cnt, SUM(e.val) AS total_val \
             FROM events e \
             JOIN dim d ON e.k = d.k \
             GROUP BY d.label \
             ORDER BY d.label ASC",
            Some(100),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(join_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(join_resp.rows.len(), 2);
    assert_eq!(
        join_resp.rows[0],
        vec![json!("Enterprise"), json!(2), json!(300)]
    );
    assert_eq!(
        join_resp.rows[1],
        vec![json!("Growth"), json!(2), json!(125)]
    );

    // 3. Remote S3 Iceberg v3 CTAS with VARIANT column + metadata check + readback!
    let table_loc = format!("s3://{BUCKET}/warehouse/variant_events");
    let ctas_sql = format!(
        "CREATE TABLE variant_events \
         LOCATION '{table_loc}' \
         WITH (FORMAT = 'iceberg', FORMAT_VERSION = '3') \
         AS SELECT id, doc, k, val FROM events"
    );
    let cp_q3 = cp.clone();
    tokio::task::spawn_blocking(move || cp_q3.execute_sql(&ctas_sql, Some(100)))
        .await
        .unwrap()
        .unwrap();

    // Verify Iceberg v3 metadata.json records `"type": "variant"`!
    let meta_json_str = {
        let objs = s3_state.objects.read().unwrap();
        let meta_key = objs
            .keys()
            .find(|k| k.ends_with(".metadata.json"))
            .expect("Iceberg metadata.json must be written to S3")
            .clone();
        String::from_utf8(objs[&meta_key].clone()).unwrap()
    };
    let meta_val: serde_json::Value = serde_json::from_str(&meta_json_str).unwrap();
    assert_eq!(meta_val["format-version"], json!(3));
    let schema_fields = meta_val["schemas"][0]["fields"].as_array().unwrap();
    let doc_field = schema_fields
        .iter()
        .find(|f| f["name"] == "doc")
        .expect("doc column in Iceberg schema");
    assert_eq!(doc_field["type"], json!("variant"));

    // Query back the remote S3 Iceberg v3 table over the 2-worker distributed cluster!
    let cp_q4 = cp.clone();
    let rb_resp = tokio::task::spawn_blocking(move || {
        cp_q4.execute_sql(
            "SELECT \
                id, \
                CAST(doc['a'] AS BIGINT) AS a_val, \
                k ->> 'org' AS org_name, \
                VARIANT_TYPEOF(doc) AS doc_ty, \
                doc \
             FROM variant_events \
             ORDER BY id ASC",
            Some(100),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rb_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(rb_resp.rows.len(), 4);
    assert_eq!(rb_resp.rows[0][0], json!(1));
    assert_eq!(rb_resp.rows[0][1], json!(2));
    assert_eq!(rb_resp.rows[0][2], json!("acme"));
    assert_eq!(rb_resp.rows[0][3], json!("object"));
    assert_eq!(rb_resp.rows[0][4], json!({"a": 2, "b": 1}));
    assert_eq!(rb_resp.rows[2][0], json!(3));
    assert_eq!(rb_resp.rows[2][1], json!(1));
    assert_eq!(rb_resp.rows[2][2], json!("beta"));

    drop(w1);
    drop(w2);
    drop(s3_shutdown);
    s3_handle.abort();
    let _ = s3_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}
