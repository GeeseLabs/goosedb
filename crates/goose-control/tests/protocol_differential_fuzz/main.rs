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

//! Randomized second-order differential fuzzing for `goose-control` HTTP/1.1
//! and PostgreSQL Wire Protocol v3.0 gateways.
//!
//! Across 100 randomized schemas and SQL queries (covering extreme `Int64`
//! values beyond `2^53`, signed zeros, booleans, decimals, dates, timestamps,
//! `Variant` JSON values, CSV/TSV delimiter/quote/CRLF/NULL edge strings,
//! aggregations, sorts, limits, unions, and empty result sets), every query is
//! verified against direct `ControlPlane::execute_sql` across:
//! - HTTP `POST /api/v1/query` (`application/json`)
//! - HTTP `POST /api/v1/jobs` + chunked `GET /api/v1/jobs/{id}/results` in `application/json`,
//!   `application/x-ndjson`, `text/csv`, and `text/tab-separated-values` (plus live `result_mode:
//!   "stream"`)
//! - PGWire v3.0 Simple Query (`'Q'`)
//! - PGWire v3.0 Extended Query (`Parse`/`Bind`/`Describe`/`Execute` with chunked `PortalSuspended`
//!   pagination)
//!
//! Also verifies multi-tenant authentication & isolation, HTTP 429 admission
//! guards, mid-stream HTTP/PGWire disconnects, and zero `portal_pool` memory
//! leaks after suspended/abandoned/unnamed portals and disconnects.

mod http_parse;
mod pg_wire;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::PgWireServer;
use goose_control::jobs::Authenticator;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json as parse_variant_json;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::Vector;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::http_parse::JVal;
use crate::http_parse::TableResult;
use crate::http_parse::parse_json;
use crate::http_parse::raw_http_request;
use crate::http_parse::verify_job_results_format;
use crate::http_parse::verify_query_endpoint_json;
use crate::pg_wire::PgClient;
use crate::pg_wire::verify_pg_result;

const NUM_SEEDS: u64 = 100;

// ---------------------------------------------------------------------------
// Deterministic PRNG (splitmix64)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0xC047_8012_2027_0002)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound.max(1)
    }

    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.usize(hi - lo)
    }

    fn bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }

    fn pick<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        &slice[self.usize(slice.len())]
    }
}

// ---------------------------------------------------------------------------
// Test server lifecycle harness
// ---------------------------------------------------------------------------

struct Servers {
    http_addr: SocketAddr,
    pg_addr: SocketAddr,
    shutdown: asyncband::shutdown::Shutdown,
    http_task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
    pg_task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
}

impl Servers {
    async fn start(control: ControlPlane) -> Self {
        let http = HttpControlServer::bind("127.0.0.1:0", control.clone())
            .await
            .unwrap();
        let http_addr = http.local_addr();
        let pg = PgWireServer::bind("127.0.0.1:0".parse().unwrap(), control)
            .await
            .unwrap();
        let pg_addr = pg.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        let http_task = tokio::spawn(http.serve(guard.watch()));
        let pg_task = tokio::spawn(pg.serve(guard.watch()));
        Self {
            http_addr,
            pg_addr,
            shutdown,
            http_task,
            pg_task,
        }
    }

    async fn stop(self) {
        self.shutdown.request_shutdown();
        self.http_task.await.unwrap().unwrap();
        self.pg_task.await.unwrap().unwrap();
    }
}

// ---------------------------------------------------------------------------
// Randomized typed table & SQL query generator
// ---------------------------------------------------------------------------

fn build_seed_table(rng: &mut Rng, table_name: &str) -> Arc<MemoryTableSource> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("big_i", DataType::Int64, true),
        Field::new("f_val", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("txt", DataType::Utf8, true),
        Field::new("dec_v", DataType::Decimal(10, 2), true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("var_j", DataType::Variant, true),
    ]);

    let n_rows = if rng.bool(1, 12) { 0 } else { rng.range(3, 36) };
    let mut cols: Vec<Vec<ScalarValue>> = (0..schema.len())
        .map(|_| Vec::with_capacity(n_rows))
        .collect();

    let tricky_strings = [
        "",
        "null",
        "NULL",
        "hello,world",
        "tab\there",
        "quote\"inside\"",
        "line1\nline2",
        "crlf\r\nend",
        "back\\slash",
        "unicode_αβγ_鹅",
        "{\"a\":1,\"b\":\"c\"}",
        "plain",
    ];

    for r in 0..n_rows {
        cols[0].push(ScalarValue::Int64(r as i64));

        let big_i = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Int64)
        } else {
            match rng.usize(6) {
                0 => ScalarValue::Int64(0),
                1 => ScalarValue::Int64(i64::MAX),
                2 => ScalarValue::Int64(i64::MIN),
                3 => ScalarValue::Int64((1i64 << 53) + 17),
                4 => ScalarValue::Int64(-((1i64 << 53) + 42)),
                _ => ScalarValue::Int64((rng.next_u64() % 200) as i64 - 100),
            }
        };
        cols[1].push(big_i);

        let f_val = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Float64)
        } else {
            match rng.usize(6) {
                0 => ScalarValue::Float64(0.0),
                1 => ScalarValue::Float64(-0.0),
                2 => ScalarValue::Float64(1.5),
                3 => ScalarValue::Float64(-1234.25),
                4 => ScalarValue::Float64(1e-6),
                _ => ScalarValue::Float64(((rng.next_u64() % 1000) as f64) / 4.0 - 125.0),
            }
        };
        cols[2].push(f_val);

        let flag = if rng.bool(1, 4) {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(rng.bool(1, 2))
        };
        cols[3].push(flag);

        let txt = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8((*rng.pick(&tricky_strings)).to_owned())
        };
        cols[4].push(txt);

        let dec_v = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Decimal(10, 2))
        } else {
            let unscaled = ((rng.next_u64() % 20_000) as i128) - 10_000;
            ScalarValue::Decimal128(unscaled, 10, 2)
        };
        cols[5].push(dec_v);

        let dt = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(19_000 + (rng.usize(400) as i32))
        };
        cols[6].push(dt);

        let ts = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::TimestampMicros)
        } else {
            let base = 1_700_000_000_000_000i64;
            ScalarValue::TimestampMicros(base + (rng.usize(100_000) as i64) * 1_000)
        };
        cols[7].push(ts);

        let var_j = if rng.bool(1, 5) {
            ScalarValue::Null(DataType::Variant)
        } else {
            let jtxt = *rng.pick(&[
                "null",
                "\"null\"",
                "\"hello, \\\"world\\\"\"",
                "42",
                "true",
                "[1, \"two\", null]",
                "{\"k\": \"v\", \"n\": 7}",
            ]);
            ScalarValue::Variant(parse_variant_json(jtxt).unwrap())
        };
        cols[8].push(var_j);
    }

    let mut batches = Vec::new();
    let chunk_size = rng.range(1, 9);
    let mut off = 0usize;
    while off < n_rows {
        let len = (n_rows - off).min(chunk_size);
        let vecs = schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, f)| Vector::from_scalars(&f.data_type, &cols[c][off..off + len]).unwrap())
            .collect();
        batches.push(RowVector::new(Arc::new(schema.clone()), vecs).unwrap());
        off += len;
    }

    Arc::new(MemoryTableSource::new(table_name, schema, batches))
}

fn gen_sql_query(rng: &mut Rng, table_name: &str, seed_idx: u64) -> String {
    match seed_idx % 8 {
        0 => format!(
            "SELECT id, big_i, f_val, flag, txt, dec_v, dt, ts, var_j FROM {table_name} ORDER BY id ASC"
        ),
        1 => {
            let lim = rng.range(1, 15);
            let off = rng.usize(4);
            format!(
                "SELECT id, txt, big_i, var_j FROM {table_name} WHERE id >= {off} ORDER BY id DESC LIMIT {lim}"
            )
        }
        2 => format!(
            "SELECT flag, COUNT(*) AS cnt, MIN(big_i) AS min_i, MAX(txt) AS max_t, SUM(dec_v) AS sum_d \
             FROM {table_name} GROUP BY flag ORDER BY flag ASC NULLS FIRST"
        ),
        3 => format!(
            "SELECT id, CASE WHEN flag THEN txt ELSE 'fallback' END AS c_txt, big_i \
             FROM {table_name} WHERE txt IS NOT NULL OR flag IS NULL ORDER BY id ASC"
        ),
        4 => format!("SELECT id, txt, dt, ts FROM {table_name} WHERE 1 = 0 ORDER BY id ASC"),
        5 => format!(
            "SELECT id, txt, flag FROM {table_name} \
             UNION ALL \
             SELECT id + 1000 AS id, txt, flag FROM {table_name} \
             ORDER BY id ASC"
        ),
        6 => format!("SELECT id, dec_v, f_val, var_j FROM {table_name} ORDER BY id ASC"),
        _ => format!(
            "SELECT COUNT(*) AS total_cnt, COUNT(txt) AS non_null_txt, COUNT(var_j) AS non_null_var \
             FROM {table_name}"
        ),
    }
}

fn run_ground_truth(control: &ControlPlane, sql: &str) -> Result<TableResult, String> {
    let resp = control
        .execute_sql(sql, Some(10_000))
        .map_err(|e| format!("ground truth execute_sql failed: {e}"))?;
    let cols = resp.schema.fields.iter().map(|f| f.name.clone()).collect();
    let types = resp
        .schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    Ok(TableResult::from_batches(cols, types, &resp.batches))
}

async fn submit_job_and_fetch(
    addr: SocketAddr,
    sql: &str,
    auth: Option<&str>,
    tenant: Option<&str>,
    accept: &str,
    live_stream: bool,
) -> Result<(String, http_parse::RawHttpResponse), String> {
    let mut sub_headers: Vec<(&str, &str)> = vec![("Content-Type", "application/json")];
    if let Some(a) = auth {
        sub_headers.push(("Authorization", a));
    }
    if let Some(t) = tenant {
        sub_headers.push(("X-Goose-Tenant", t));
    }
    let payload = if live_stream {
        serde_json::json!({ "sql": sql, "result_mode": "stream" })
    } else {
        serde_json::json!({ "sql": sql, "wait_ms": 5000 })
    };
    let body = serde_json::to_vec(&payload).unwrap();
    let sub = raw_http_request(addr, "POST", "/api/v1/jobs", &sub_headers, Some(&body)).await?;
    if !matches!(sub.status, 200 | 202) {
        return Err(format!(
            "POST /api/v1/jobs returned status {}: {}",
            sub.status,
            String::from_utf8_lossy(&sub.body)
        ));
    }
    let JVal::Obj(kvs) = parse_json(&sub.body)? else {
        return Err("job submit response not a JSON object".to_owned());
    };
    let job_id = kvs
        .iter()
        .find_map(|(k, v)| match (k.as_str(), v) {
            ("job_id", JVal::Str(id)) => Some(id.clone()),
            _ => None,
        })
        .ok_or_else(|| "missing job_id in submit response".to_owned())?;

    let mut get_headers: Vec<(&str, &str)> = vec![("Accept", accept)];
    if let Some(a) = auth {
        get_headers.push(("Authorization", a));
    }
    if let Some(t) = tenant {
        get_headers.push(("X-Goose-Tenant", t));
    }
    let res_path = if live_stream {
        format!("/api/v1/jobs/{job_id}/results?wait_ms=5000")
    } else {
        format!("/api/v1/jobs/{job_id}/results")
    };
    let resp = raw_http_request(addr, "GET", &res_path, &get_headers, None).await?;
    Ok((job_id, resp))
}

async fn wait_portal_pool_drained(control: &ControlPlane) -> Result<(), String> {
    let pool = control.portal_pool_for_test();
    let start = fastant::Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if pool.reserved_bytes() == 0 {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err(format!(
        "portal_pool leaked {} reserved bytes after portal teardown/disconnect",
        pool.reserved_bytes()
    ))
}

// ---------------------------------------------------------------------------
// 1. Main 100-seed HTTP + PGWire differential fuzz suite
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protocol_differential_fuzz_100_seeds() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(500)), JobOptions::default())
    .unwrap();
    let servers = Servers::start(control.clone()).await;

    let mut pg = PgClient::connect(servers.pg_addr, "ada", "")
        .await
        .expect("pg connect failed");

    let mut total_suspended = 0usize;
    let mut live_stream_checks = 0usize;
    let mut empty_result_checks = 0usize;

    for seed_idx in 0..NUM_SEEDS {
        let mut rng = Rng::new(seed_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA_33CC);
        let tbl = format!("fuzz_t_{seed_idx}");
        let src = build_seed_table(&mut rng, &tbl);
        control.catalog.register_custom_table(&tbl, src);

        let sql = gen_sql_query(&mut rng, &tbl, seed_idx);
        let gt = run_ground_truth(&control, &sql)
            .unwrap_or_else(|e| panic!("seed {seed_idx} ({sql}): {e}"));
        if gt.rows.is_empty() {
            empty_result_checks += 1;
        }

        // (A) HTTP POST /api/v1/query (JSON)
        let q_body = serde_json::to_vec(&serde_json::json!({ "sql": sql })).unwrap();
        let q_resp = raw_http_request(
            servers.http_addr,
            "POST",
            "/api/v1/query",
            &[("Content-Type", "application/json")],
            Some(&q_body),
        )
        .await
        .unwrap_or_else(|e| panic!("seed {seed_idx} /api/v1/query transport error: {e}"));
        assert_eq!(
            q_resp.status,
            200,
            "seed {seed_idx} /api/v1/query failed: {}",
            String::from_utf8_lossy(&q_resp.body)
        );
        verify_query_endpoint_json(&q_resp.body, &gt)
            .unwrap_or_else(|e| panic!("seed {seed_idx} /api/v1/query mismatch ({sql}): {e}"));

        // (B) HTTP POST /api/v1/jobs + GET /api/v1/jobs/{id}/results across all 4 formats
        let formats = [
            ("json", "application/json"),
            ("ndjson", "application/x-ndjson"),
            ("csv", "text/csv"),
            ("tsv", "text/tab-separated-values"),
        ];
        // Test all 4 formats on every 5th seed, and rotate 2 formats per remaining seed,
        // guaranteeing every format is verified >= 50 times across the 100 seeds.
        let selected: Vec<(&str, &str)> = if seed_idx % 5 == 0 {
            formats.to_vec()
        } else {
            let a = (seed_idx as usize) % formats.len();
            let b = (a + 1) % formats.len();
            vec![formats[a], formats[b]]
        };
        for (fmt, accept) in selected {
            let (_, resp) =
                submit_job_and_fetch(servers.http_addr, &sql, None, None, accept, false)
                    .await
                    .unwrap_or_else(|e| panic!("seed {seed_idx} job/{fmt} failed: {e}"));
            assert_eq!(
                resp.status,
                200,
                "seed {seed_idx} job/{fmt} status {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            );
            assert!(
                resp.was_chunked,
                "seed {seed_idx} job/{fmt} expected chunked transfer encoding"
            );
            if fmt == "ndjson" {
                assert!(
                    resp.headers.contains_key("x-goose-schema"),
                    "seed {seed_idx} NDJSON missing X-Goose-Schema header"
                );
            }
            verify_job_results_format(fmt, &resp.body, &gt)
                .unwrap_or_else(|e| panic!("seed {seed_idx} job/{fmt} mismatch ({sql}): {e}"));
        }

        // (C) Live streaming (`result_mode: "stream"`) on every 4th seed
        if seed_idx % 4 == 0 {
            let (fmt, accept) = match (seed_idx / 4) % 3 {
                0 => ("ndjson", "application/x-ndjson"),
                1 => ("csv", "text/csv"),
                _ => ("tsv", "text/tab-separated-values"),
            };
            let (_, resp) = submit_job_and_fetch(servers.http_addr, &sql, None, None, accept, true)
                .await
                .unwrap_or_else(|e| panic!("seed {seed_idx} live/{fmt} failed: {e}"));
            assert_eq!(
                resp.status,
                200,
                "seed {seed_idx} live/{fmt} status {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            );
            assert!(resp.was_chunked);
            verify_job_results_format(fmt, &resp.body, &gt)
                .unwrap_or_else(|e| panic!("seed {seed_idx} live/{fmt} mismatch ({sql}): {e}"));
            live_stream_checks += 1;
        }

        // (D) PGWire v3.0 Simple Query
        let pg_simple = pg
            .simple_query(&sql)
            .await
            .unwrap_or_else(|e| panic!("seed {seed_idx} PG simple failed ({sql}): {e}"));
        verify_pg_result(&pg_simple, &gt)
            .unwrap_or_else(|e| panic!("seed {seed_idx} PG simple mismatch ({sql}): {e}"));

        // (E) PGWire v3.0 Extended Query with PortalSuspended pagination
        let page_size = rng.range(1, 5) as i32;
        let stmt_name = if seed_idx % 2 == 0 {
            String::new()
        } else {
            format!("s_{seed_idx}")
        };
        let portal_name = if seed_idx % 3 == 0 {
            String::new()
        } else {
            format!("p_{seed_idx}")
        };
        let pg_ext = pg
            .extended_query_paged(&stmt_name, &portal_name, &sql, page_size)
            .await
            .unwrap_or_else(|e| panic!("seed {seed_idx} PG extended failed ({sql}): {e}"));
        verify_pg_result(&pg_ext, &gt)
            .unwrap_or_else(|e| panic!("seed {seed_idx} PG extended mismatch ({sql}): {e}"));
        if gt.rows.len() >= page_size as usize && !gt.rows.is_empty() {
            assert!(
                pg_ext.suspended_count >= 1,
                "seed {seed_idx}: expected PortalSuspended for {} rows with page_size={page_size}",
                gt.rows.len()
            );
        }
        total_suspended += pg_ext.suspended_count;

        wait_portal_pool_drained(&control)
            .await
            .unwrap_or_else(|e| panic!("seed {seed_idx}: {e}"));
    }

    assert!(
        total_suspended >= 50,
        "expected >= 50 PortalSuspended roundtrips, got {total_suspended}"
    );
    assert!(
        live_stream_checks >= 25,
        "expected >= 25 live stream checks, got {live_stream_checks}"
    );
    assert!(
        empty_result_checks >= 10,
        "expected >= 10 empty result checks, got {empty_result_checks}"
    );

    pg.terminate().await;
    wait_portal_pool_drained(&control).await.unwrap();
    servers.stop().await;
}

// ---------------------------------------------------------------------------
// 2. Multi-tenant isolation, 429 admission guard, mid-stream disconnects, abandoned/unnamed portal
//    cleanup, and cancellation conservation
// ---------------------------------------------------------------------------

fn make_principal(subject: &str, tenant: &str, scopes: &[&str]) -> Principal {
    Principal {
        subject: subject.into(),
        tenant: tenant.into(),
        scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
        ..Principal::operator()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protocol_tenant_isolation_limits_and_disconnect_conservation() {
    let mut table = StaticTokens::default();
    table
        .add(
            "tok-alice",
            make_principal("alice", "alpha", &["query:read"]),
        )
        .unwrap();
    table
        .add("tok-bob", make_principal("bob", "beta", &["query:read"]))
        .unwrap();
    let options = JobOptions {
        authenticator: Some(Authenticator::Static(table)),
        ..JobOptions::default()
    };
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(200)), options)
    .unwrap();

    let mut rng = Rng::new(0x1234_5678);
    let src = build_seed_table(&mut rng, "iso_tbl");
    control.catalog.register_custom_table("iso_tbl", src);

    let servers = Servers::start(control.clone()).await;

    // 1. Unauthenticated HTTP request must fail with 401.
    let unauth = raw_http_request(
        servers.http_addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        Some(br#"{"sql":"SELECT 1"}"#),
    )
    .await
    .unwrap();
    assert_eq!(unauth.status, 401, "unauthenticated request must be 401");

    // 2. Multi-tenant isolation + concurrent execution: alice (tenant alpha) and bob (tenant beta)
    //    run in parallel without cross-talk, and bob receives 404 on alice's job status and
    //    results.
    let sql = "SELECT id, txt FROM iso_tbl ORDER BY id ASC";
    let gt = run_ground_truth(&control, sql).unwrap();
    let (alice_pair, bob_pair) = tokio::join!(
        submit_job_and_fetch(
            servers.http_addr,
            sql,
            Some("Bearer tok-alice"),
            Some("alpha"),
            "application/x-ndjson",
            false,
        ),
        submit_job_and_fetch(
            servers.http_addr,
            sql,
            Some("Bearer tok-bob"),
            Some("beta"),
            "text/csv",
            false,
        ),
    );
    let (alice_job, alice_res) = alice_pair.unwrap();
    let (_, bob_res) = bob_pair.unwrap();
    assert_eq!(alice_res.status, 200);
    assert_eq!(bob_res.status, 200);
    verify_job_results_format("ndjson", &alice_res.body, &gt).unwrap();
    verify_job_results_format("csv", &bob_res.body, &gt).unwrap();

    for path in [
        format!("/api/v1/jobs/{alice_job}"),
        format!("/api/v1/jobs/{alice_job}/results"),
    ] {
        let cross = raw_http_request(
            servers.http_addr,
            "GET",
            &path,
            &[
                ("Authorization", "Bearer tok-bob"),
                ("X-Goose-Tenant", "beta"),
                ("Accept", "application/x-ndjson"),
            ],
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            cross.status, 404,
            "cross-tenant read on {path} must return 404, got {}",
            cross.status
        );
    }

    // 3. Admission / scan budget guard returns strict 429 (`quota_exceeded`).
    let over_limit = serde_json::to_vec(&serde_json::json!({
        "sql": sql,
        "dry_run": true,
        "limits": { "max_scan_bytes": 0 }
    }))
    .unwrap();
    let guard_resp = raw_http_request(
        servers.http_addr,
        "POST",
        "/api/v1/query",
        &[
            ("Content-Type", "application/json"),
            ("Authorization", "Bearer tok-alice"),
            ("X-Goose-Tenant", "alpha"),
        ],
        Some(&over_limit),
    )
    .await
    .unwrap();
    assert_eq!(
        guard_resp.status,
        429,
        "expected HTTP 429 QuotaExceeded, got {}: {}",
        guard_resp.status,
        String::from_utf8_lossy(&guard_resp.body)
    );

    // 4. Direct engine cancellation returns Cancelled cleanly.
    let cancel = Arc::new(AtomicBool::new(true));
    let err = control
        .execute_sql_with_cancel(sql, Some(100), cancel)
        .expect_err("pre-cancelled execute_sql must return Cancelled");
    assert_eq!(err.code, ErrorCode::Cancelled);

    // 5. Mid-stream HTTP TCP drop on a live stream must not hang or leak resources.
    let stream_body = serde_json::to_vec(&serde_json::json!({
        "sql": "SELECT id, txt FROM iso_tbl ORDER BY id ASC",
        "result_mode": "stream"
    }))
    .unwrap();
    let sub = raw_http_request(
        servers.http_addr,
        "POST",
        "/api/v1/jobs",
        &[
            ("Content-Type", "application/json"),
            ("Authorization", "Bearer tok-alice"),
            ("X-Goose-Tenant", "alpha"),
        ],
        Some(&stream_body),
    )
    .await
    .unwrap();
    assert!(matches!(sub.status, 200 | 202));
    let JVal::Obj(kvs) = parse_json(&sub.body).unwrap() else {
        panic!("bad submit body");
    };
    let stream_id = kvs
        .iter()
        .find_map(|(k, v)| match (k.as_str(), v) {
            ("job_id", JVal::Str(id)) => Some(id.clone()),
            _ => None,
        })
        .unwrap();
    {
        let mut raw_conn = TcpStream::connect(servers.http_addr).await.unwrap();
        let req = format!(
            "GET /api/v1/jobs/{stream_id}/results?wait_ms=5000 HTTP/1.1\r\n\
             Host: {}\r\n\
             Authorization: Bearer tok-alice\r\n\
             X-Goose-Tenant: alpha\r\n\
             Accept: application/x-ndjson\r\n\
             Connection: close\r\n\r\n",
            servers.http_addr
        );
        raw_conn.write_all(req.as_bytes()).await.unwrap();
        let mut probe = [0u8; 32];
        let _ = raw_conn.read(&mut probe).await;
        // Abruptly drop TCP socket before reading the rest of the chunked stream.
    }

    // 6. PGWire suspended portals: (a) Named suspended portal pins memory, then explicit Close+Sync
    //    releases to 0. (b) Unnamed suspended portal pins memory, then Sync releases to 0. (c)
    //    Abrupt TCP drop while a suspended portal is pinned releases portal_pool to 0.
    let multi_sql = "SELECT id, txt FROM iso_tbl ORDER BY id ASC";
    assert!(gt.rows.len() >= 3);
    let mut pg = PgClient::connect(servers.pg_addr, "alice", "tok-alice")
        .await
        .unwrap();
    pg.open_suspended_portal("p_named", multi_sql)
        .await
        .unwrap();
    assert!(
        control.portal_pool_for_test().reserved_bytes() > 0,
        "suspended named portal must charge portal_pool"
    );
    pg.close_portal_and_sync("p_named").await.unwrap();
    wait_portal_pool_drained(&control).await.unwrap();

    pg.open_suspended_portal("", multi_sql).await.unwrap();
    assert!(
        control.portal_pool_for_test().reserved_bytes() > 0,
        "suspended unnamed portal must charge portal_pool"
    );
    pg.sync().await.unwrap();
    // Unnamed portal is replaced/cleaned on subsequent simple query or close.
    let check_res = pg.simple_query("SELECT 1 AS ok").await.unwrap();
    assert_eq!(check_res.rows, vec![vec![Some("1".to_owned())]]);
    pg.close_portal_and_sync("").await.unwrap();
    wait_portal_pool_drained(&control).await.unwrap();

    // Abrupt TCP drop while a suspended portal holds a MemoryReservation:
    pg.open_suspended_portal("p_abandoned", multi_sql)
        .await
        .unwrap();
    assert!(control.portal_pool_for_test().reserved_bytes() > 0);
    drop(pg);
    wait_portal_pool_drained(&control).await.unwrap();

    // Server remains fully healthy after all abrupt disconnects.
    let mut pg_after = PgClient::connect(servers.pg_addr, "bob", "tok-bob")
        .await
        .unwrap();
    let after_res = pg_after.simple_query(multi_sql).await.unwrap();
    verify_pg_result(&after_res, &gt).unwrap();
    pg_after.terminate().await;

    wait_portal_pool_drained(&control).await.unwrap();
    servers.stop().await;
}
