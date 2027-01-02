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

//! Second-order black-box state-machine fuzzer over a multi-file partitioned Iceberg table
//! under zero-trust RBAC (`r:` / `m:` / `rw:` location grants + `query:read` / `query:maintain` /
//! `query:write` tokens + `sandbox_deny_local`), verifying `INSERT`, `MERGE`, `DELETE`,
//! `OPTIMIZE`, `TRUNCATE`, and `AT (VERSION => ...)` Time-Travel across HTTP `/api/v1/query`,
//! HTTP `/api/v1/jobs`, PGWire Extended, and 2-worker distributed execution.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;

use serde_json::Value;
use serde_json::json;

use crate::TestRng;
use crate::payload_matrix::run_http_job_json_rows;
use crate::wire_clients::OID_INT8;
use crate::wire_clients::OID_NUMERIC;
use crate::wire_clients::OID_TEXT;
use crate::wire_clients::PgParam;
use crate::wire_clients::PgWireClient;
use crate::wire_clients::http_post_json;

pub const WRITER_TOKEN: &str = "tok-writer-sm";
pub const MAINTAINER_TOKEN: &str = "tok-maintainer-sm";
pub const READER_TOKEN: &str = "tok-reader-sm";

type MergeSrcRow = (i64, String, Option<String>, Option<String>, i64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRow {
    pub id: i64,
    pub region: String,
    pub tag: Option<String>,
    pub amount_scaled: Option<i128>, // DECIMAL(18, 6) scaled by 1_000_000
}

impl ModelRow {
    fn amount_str(&self) -> Option<String> {
        self.amount_scaled.map(format_dec18_6)
    }
}

fn format_dec18_6(scaled: i128) -> String {
    let neg = scaled < 0;
    let abs = scaled.unsigned_abs();
    let whole = abs / 1_000_000;
    let frac = abs % 1_000_000;
    if neg {
        format!("-{whole}.{frac:06}")
    } else {
        format!("{whole}.{frac:06}")
    }
}

const REGIONS: &[&str] = &["us", "eu", "ap"];

const EXTREME_TAGS: &[Option<&str>] = &[
    Some(""),
    Some("short"),
    Some("long_tag_exceeding_sixteen_bytes_payload_alpha_🦆"),
    Some("O'Brien''s_long_tag_exceeding_sixteen_bytes_beta"),
    Some("a\0b"),
    None,
];

const EXTREME_AMOUNTS: &[Option<i128>] = &[
    Some(0),
    Some(1),
    Some(-1),
    Some(999_999_999_999_999_999),
    Some(-999_999_999_999_999_999),
    Some(42_500_000),
    None,
];

fn random_row(rng: &mut TestRng, id: i64) -> ModelRow {
    ModelRow {
        id,
        region: (*rng.pick(REGIONS)).to_owned(),
        tag: rng.pick(EXTREME_TAGS).map(str::to_owned),
        amount_scaled: *rng.pick(EXTREME_AMOUNTS),
    }
}

fn sql_escape(s: &str) -> String {
    s.replace('\'', "''")
}

fn row_values_sql(row: &ModelRow) -> String {
    let tag_sql = match &row.tag {
        Some(t) => format!("'{}'", sql_escape(t)),
        None => "CAST(NULL AS VARCHAR)".to_owned(),
    };
    let amt_sql = match row.amount_str() {
        Some(a) => format!("CAST('{a}' AS DECIMAL(18, 6))"),
        None => "CAST(NULL AS DECIMAL(18, 6))".to_owned(),
    };
    format!("({}, '{}', {tag_sql}, {amt_sql})", row.id, row.region)
}

async fn latest_snapshot_id(http_addr: SocketAddr, table_fq: &str) -> i64 {
    let body = json!({
        "sql": format!("SELECT snapshot_id FROM iceberg_snapshots('{table_fq}') ORDER BY committed_at DESC LIMIT 1"),
        "wait_ms": 5000
    });
    let resp = http_post_json(
        http_addr,
        "/api/v1/query",
        &body,
        Some(READER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        resp.status,
        200,
        "iceberg_snapshots failed: {}",
        resp.text()
    );
    let rows = resp.json().unwrap()["rows"].as_array().unwrap().clone();
    assert_eq!(
        rows.len(),
        1,
        "expected at least one snapshot for {table_fq}"
    );
    rows[0][0]
        .as_i64()
        .or_else(|| rows[0][0].as_str().and_then(|s| s.parse::<i64>().ok()))
        .expect("snapshot_id must be integer")
}

fn expected_rows_vec(
    model: &BTreeMap<i64, ModelRow>,
) -> Vec<(i64, String, Option<String>, Option<String>)> {
    model
        .values()
        .map(|r| (r.id, r.region.clone(), r.tag.clone(), r.amount_str()))
        .collect()
}

fn parse_http_model_rows(rows: &[Value]) -> Vec<(i64, String, Option<String>, Option<String>)> {
    rows.iter()
        .map(|r| {
            let id = r[0].as_i64().unwrap();
            let region = r[1].as_str().unwrap().to_owned();
            let tag = r[2].as_str().map(str::to_owned);
            let amt = r[3].as_str().map(str::to_owned);
            (id, region, tag, amt)
        })
        .collect()
}

async fn assert_table_matches_model(
    http_addr: SocketAddr,
    pg_reader: &mut PgWireClient,
    sql: &str,
    model: &BTreeMap<i64, ModelRow>,
    ctx: &str,
) {
    let expected = expected_rows_vec(model);

    // 1. Reader principal via HTTP /api/v1/query
    let body = json!({ "sql": sql, "wait_ms": 5000 });
    let q_resp = http_post_json(
        http_addr,
        "/api/v1/query",
        &body,
        Some(READER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        q_resp.status,
        200,
        "{ctx} HTTP /query failed: {}",
        q_resp.text()
    );
    let q_rows = parse_http_model_rows(q_resp.json().unwrap()["rows"].as_array().unwrap());
    assert_eq!(q_rows, expected, "{ctx} HTTP /query mismatch vs model");

    // 2. Reader principal via HTTP /api/v1/jobs (paginated + distributed workers)
    let (_, job_raw) = run_http_job_json_rows(http_addr, Some(READER_TOKEN), &body, 3)
        .await
        .unwrap_or_else(|e| panic!("{ctx} HTTP /jobs failed: {e}"));
    let job_rows = parse_http_model_rows(&job_raw);
    assert_eq!(job_rows, expected, "{ctx} HTTP /jobs mismatch vs model");

    // 3. Reader principal via PGWire Extended Query (under sandbox_deny_local = true)
    let pg_out = pg_reader
        .extended_query("st_verify", "pt_verify", sql, &[], &[], 2)
        .await
        .unwrap()
        .unwrap_or_else(|e| {
            panic!(
                "{ctx} PGWire extended verify failed [{}]: {}",
                e.sqlstate, e.message
            )
        });
    let pg_rows: Vec<(i64, String, Option<String>, Option<String>)> = pg_out
        .rows
        .iter()
        .map(|r| {
            let id = std::str::from_utf8(r[0].as_deref().unwrap())
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let region = std::str::from_utf8(r[1].as_deref().unwrap())
                .unwrap()
                .to_owned();
            let tag = r[2]
                .as_deref()
                .map(|b| std::str::from_utf8(b).unwrap().to_owned());
            let amt = r[3]
                .as_deref()
                .map(|b| std::str::from_utf8(b).unwrap().to_owned());
            (id, region, tag, amt)
        })
        .collect();
    assert_eq!(pg_rows, expected, "{ctx} PGWire extended mismatch vs model");
}

async fn verify_zero_trust_denials(
    http_addr: SocketAddr,
    pg_addr: SocketAddr,
    pg_reader: &mut PgWireClient,
    pg_maint: &mut PgWireClient,
    table_fq: &str,
    outside_csv: &Path,
) {
    // Reader must be denied INSERT, DELETE, OPTIMIZE, TRUNCATE, and /api/v1/uploads.
    for denied_sql in [
        format!(
            "INSERT INTO {table_fq} VALUES (999999, 'us', 'denied', CAST('1.000000' AS DECIMAL(18, 6)))"
        ),
        format!("DELETE FROM {table_fq} WHERE id = 1"),
        format!("OPTIMIZE TABLE {table_fq}"),
        format!("TRUNCATE TABLE {table_fq}"),
    ] {
        let r = http_post_json(
            http_addr,
            "/api/v1/query",
            &json!({ "sql": denied_sql, "wait_ms": 5000 }),
            Some(READER_TOKEN),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            r.status,
            403,
            "reader must be denied '{denied_sql}': {}",
            r.text()
        );
    }

    let r_up = http_post_json(
        http_addr,
        "/api/v1/uploads?format=csv",
        &json!("id\n1\n"),
        Some(READER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        r_up.status,
        403,
        "reader upload must be 403: {}",
        r_up.text()
    );

    // Maintainer (`m:` + `query:maintain`) must be denied INSERT, DELETE, MERGE, TRUNCATE, upload.
    for denied_sql in [
        format!(
            "INSERT INTO {table_fq} VALUES (999998, 'eu', 'denied', CAST('1.000000' AS DECIMAL(18, 6)))"
        ),
        format!("DELETE FROM {table_fq} WHERE id = 1"),
        format!("TRUNCATE TABLE {table_fq}"),
        format!(
            "MERGE INTO {table_fq} AS t USING (SELECT 999997 AS id, 'ap' AS region, 'm' AS tag, CAST('1.000000' AS DECIMAL(18, 6)) AS amount) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, region, tag, amount) VALUES (s.id, s.region, s.tag, s.amount)"
        ),
    ] {
        let r = http_post_json(
            http_addr,
            "/api/v1/query",
            &json!({ "sql": denied_sql, "wait_ms": 5000 }),
            Some(MAINTAINER_TOKEN),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            r.status,
            403,
            "maintainer must be denied '{denied_sql}': {}",
            r.text()
        );
    }

    let m_up = http_post_json(
        http_addr,
        "/api/v1/uploads?format=csv",
        &json!("id\n1\n"),
        Some(MAINTAINER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        m_up.status,
        403,
        "maintainer upload must be 403: {}",
        m_up.text()
    );

    // Unlisted local file outside grants must be denied across HTTP (even for writer) & PGWire.
    let escape_sql = format!("SELECT * FROM '{}'", outside_csv.display());
    for (who, tok) in [
        ("writer", WRITER_TOKEN),
        ("maintainer", MAINTAINER_TOKEN),
        ("reader", READER_TOKEN),
    ] {
        let r = http_post_json(
            http_addr,
            "/api/v1/query",
            &json!({ "sql": escape_sql, "wait_ms": 5000 }),
            Some(tok),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            r.status,
            403,
            "{who} reading outside grant path must be 403: {}",
            r.text()
        );
    }

    let pg_escape = pg_reader.simple_query(&escape_sql).await.unwrap();
    assert!(
        pg_escape.is_err(),
        "PGWire reader with allow_local_paths=false must reject ungranted outside local file"
    );
    let pg_maint_write = pg_maint
        .simple_query(&format!("DELETE FROM {table_fq} WHERE id = 1"))
        .await
        .unwrap();
    assert!(
        pg_maint_write.is_err(),
        "PGWire maintainer must be denied DELETE"
    );

    // Dedicated PGWire session that escalates into locked `sandbox_deny_local = true`:
    // must deny even the granted local Iceberg warehouse AND refuse relaxation, while still
    // permitting pure in-memory queries.
    let mut pg_sandboxed = PgWireClient::connect(pg_addr, "reader", READER_TOKEN)
        .await
        .unwrap();
    pg_sandboxed
        .simple_query("SET sandbox_deny_local = true")
        .await
        .unwrap()
        .unwrap();
    pg_sandboxed
        .simple_query("SET sandbox_lock = true")
        .await
        .unwrap()
        .unwrap();
    let denied_iceberg = pg_sandboxed
        .simple_query(&format!("SELECT COUNT(*) FROM {table_fq}"))
        .await
        .unwrap();
    assert!(
        denied_iceberg.is_err(),
        "sandbox_deny_local=true must deny local-warehouse Iceberg scan"
    );
    let denied_outside = pg_sandboxed.simple_query(&escape_sql).await.unwrap();
    assert!(
        denied_outside.is_err(),
        "sandbox_deny_local=true must deny outside local file"
    );
    let pg_unlock = pg_sandboxed
        .simple_query("SET sandbox_deny_local = false")
        .await
        .unwrap();
    assert!(
        pg_unlock.is_err(),
        "locked PGWire sandbox_deny_local must refuse relaxation"
    );
    let mem_ok = pg_sandboxed
        .simple_query("SELECT 42 AS ok")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mem_ok.rows.len(), 1);
    assert_eq!(mem_ok.rows[0][0].as_deref(), Some(&b"42"[..]));
}

/// Runs one randomized deterministic state-machine seed against `table_fq` (an Iceberg table
/// registered in the coordinator catalog) and asserts full snapshot & rowset parity + zero-trust
/// enforcement at every step.
pub async fn run_iceberg_state_machine_seed(
    seed: u64,
    http_addr: SocketAddr,
    pg_addr: SocketAddr,
    table_fq: &str,
    outside_csv: &Path,
) {
    let mut rng = TestRng::new(seed ^ 0x1CEB_E260_57A7_E001);
    let mut model: BTreeMap<i64, ModelRow> = BTreeMap::new();
    let mut snapshots: Vec<(i64, BTreeMap<i64, ModelRow>)> = Vec::new();
    let mut next_id: i64 = 1;

    // Create partitioned Iceberg table via Writer HTTP /api/v1/query
    let create_sql = format!(
        "CREATE TABLE {table_fq} (id BIGINT, region VARCHAR, tag VARCHAR, amount DECIMAL(18, 6)) \
         USING ICEBERG PARTITION BY (region)"
    );
    let create_resp = http_post_json(
        http_addr,
        "/api/v1/query",
        &json!({ "sql": create_sql, "wait_ms": 5000 }),
        Some(WRITER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        create_resp.status,
        200,
        "seed {seed}: CREATE TABLE failed: {}",
        create_resp.text()
    );

    // Connect PGWire clients for writer, maintainer, and reader (governed by LocationGrants + RBAC)
    let mut pg_writer = PgWireClient::connect(pg_addr, "writer", WRITER_TOKEN)
        .await
        .unwrap();
    let mut pg_maint = PgWireClient::connect(pg_addr, "maintainer", MAINTAINER_TOKEN)
        .await
        .unwrap();
    let mut pg_reader = PgWireClient::connect(pg_addr, "reader", READER_TOKEN)
        .await
        .unwrap();

    let select_cur = format!(
        "SELECT id, region, tag, CAST(amount AS VARCHAR) AS amt FROM {table_fq} ORDER BY id"
    );

    // Execute 12 randomized transitions covering INSERT (HTTP /query, HTTP /jobs, PGWire Extended),
    // MERGE, DELETE, OPTIMIZE (Maintainer m:), TRUNCATE, and Time-Travel verification.
    let steps: Vec<u8> = vec![
        0, // initial multi-row INSERT via HTTP /query
        1, // second INSERT via PGWire Extended with bound params (creates multi-file snapshot)
        2, // DELETE creating positional deletes
        3, // MERGE (update + delete + insert)
        4, // OPTIMIZE via Maintainer (`m:` grant + `query:maintain`)
        0, // randomized INSERT
        2, // randomized DELETE
        3, // randomized MERGE
        4, // second OPTIMIZE via Maintainer
        5, // TRUNCATE TABLE (preserves historical snapshots for Time-Travel!)
        1, // post-truncate INSERT via PGWire Extended
        3, // post-truncate MERGE
    ];

    for (step_idx, op) in steps.into_iter().enumerate() {
        let ctx = format!("seed={seed} step={step_idx} op={op}");
        match op {
            0 => {
                // Multi-row INSERT via HTTP /api/v1/query or /api/v1/jobs
                let count = rng.range(2, 5);
                let mut rows = Vec::with_capacity(count);
                for _ in 0..count {
                    let row = random_row(&mut rng, next_id);
                    next_id += 1;
                    model.insert(row.id, row.clone());
                    rows.push(row);
                }
                let vals = rows
                    .iter()
                    .map(row_values_sql)
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!("INSERT INTO {table_fq} VALUES {vals}");
                if rng.bool(1, 2) {
                    let r = http_post_json(
                        http_addr,
                        "/api/v1/query",
                        &json!({ "sql": sql, "wait_ms": 5000 }),
                        Some(WRITER_TOKEN),
                        Some("application/json"),
                        &[],
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        r.status,
                        200,
                        "{ctx} HTTP /query INSERT failed: {}",
                        r.text()
                    );
                } else {
                    run_http_job_json_rows(
                        http_addr,
                        Some(WRITER_TOKEN),
                        &json!({ "sql": sql, "wait_ms": 5000 }),
                        2,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{ctx} HTTP /jobs INSERT failed: {e}"));
                }
            }
            1 => {
                // Parameterized INSERT via PGWire Extended Query (binary + text params!)
                let row = random_row(&mut rng, next_id);
                next_id += 1;
                let tag_param = match &row.tag {
                    Some(t) => PgParam::text(t),
                    None => PgParam::Null,
                };
                let amt_param = match row.amount_str() {
                    Some(ref a) => PgParam::bin_numeric(a),
                    None => PgParam::Null,
                };
                pg_writer
                    .extended_query(
                        &format!("ins_{seed}_{step_idx}"),
                        &format!("pins_{seed}_{step_idx}"),
                        &format!("INSERT INTO {table_fq} VALUES ($1, $2, $3, $4)"),
                        &[OID_INT8, OID_TEXT, OID_TEXT, OID_NUMERIC],
                        &[
                            PgParam::bin_i64(row.id),
                            PgParam::text(&row.region),
                            tag_param,
                            amt_param,
                        ],
                        0,
                    )
                    .await
                    .unwrap()
                    .unwrap_or_else(|e| {
                        panic!("{ctx} PGWire INSERT failed [{}]: {}", e.sqlstate, e.message)
                    });
                model.insert(row.id, row);
            }
            2 => {
                // DELETE one existing key (if non-empty) via HTTP /query with param
                if let Some(&victim_id) = model.keys().nth(rng.usize(model.len().max(1))) {
                    let r = http_post_json(
                        http_addr,
                        "/api/v1/query",
                        &json!({
                            "sql": format!("DELETE FROM {table_fq} WHERE id = $1"),
                            "params": { "1": victim_id },
                            "wait_ms": 5000
                        }),
                        Some(WRITER_TOKEN),
                        Some("application/json"),
                        &[],
                    )
                    .await
                    .unwrap();
                    assert_eq!(r.status, 200, "{ctx} DELETE failed: {}", r.text());
                    model.remove(&victim_id);
                }
            }
            3 => {
                // MERGE INTO: update one existing row, delete another existing row (if >= 2),
                // and insert one fresh row.
                let existing_ids: Vec<i64> = model.keys().copied().collect();
                let mut src_rows: Vec<MergeSrcRow> = Vec::new();
                if let Some(&upd_id) = existing_ids.first() {
                    let updated = random_row(&mut rng, upd_id);
                    src_rows.push((
                        updated.id,
                        updated.region.clone(),
                        updated.tag.clone(),
                        updated.amount_str(),
                        1, // action=1 -> UPDATE
                    ));
                    model.insert(upd_id, updated);
                }
                if existing_ids.len() >= 2 {
                    let del_id = existing_ids[existing_ids.len() - 1];
                    src_rows.push((del_id, "us".to_owned(), None, None, 2)); // action=2 -> DELETE
                    model.remove(&del_id);
                }
                let fresh = random_row(&mut rng, next_id);
                next_id += 1;
                src_rows.push((
                    fresh.id,
                    fresh.region.clone(),
                    fresh.tag.clone(),
                    fresh.amount_str(),
                    0, // action=0 -> INSERT
                ));
                model.insert(fresh.id, fresh);

                let src_vals = src_rows
                    .iter()
                    .map(|(id, reg, tag, amt, act)| {
                        let t = match tag {
                            Some(s) => format!("'{}'", sql_escape(s)),
                            None => "CAST(NULL AS VARCHAR)".to_owned(),
                        };
                        let a = match amt {
                            Some(s) => format!("CAST('{s}' AS DECIMAL(18, 6))"),
                            None => "CAST(NULL AS DECIMAL(18, 6))".to_owned(),
                        };
                        format!("({id}, '{reg}', {t}, {a}, {act})")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let merge_sql = format!(
                    "MERGE INTO {table_fq} AS t \
                     USING (SELECT * FROM (VALUES {src_vals}) AS v(id, region, tag, amount, act)) AS s \
                     ON t.id = s.id \
                     WHEN MATCHED AND s.act = 2 THEN DELETE \
                     WHEN MATCHED AND s.act = 1 THEN UPDATE SET region = s.region, tag = s.tag, amount = s.amount \
                     WHEN NOT MATCHED THEN INSERT (id, region, tag, amount) VALUES (s.id, s.region, s.tag, s.amount)"
                );
                let r = http_post_json(
                    http_addr,
                    "/api/v1/query",
                    &json!({ "sql": merge_sql, "wait_ms": 5000 }),
                    Some(WRITER_TOKEN),
                    Some("application/json"),
                    &[],
                )
                .await
                .unwrap();
                assert_eq!(r.status, 200, "{ctx} MERGE failed: {}", r.text());
            }
            4 => {
                // OPTIMIZE via Maintainer (`m:` grant + `query:maintain` scope, zero data-write
                // rights)
                let opt_sql = format!("OPTIMIZE TABLE {table_fq} WITH (DATA, MANIFESTS)");
                let r = http_post_json(
                    http_addr,
                    "/api/v1/query",
                    &json!({ "sql": opt_sql, "wait_ms": 10_000 }),
                    Some(MAINTAINER_TOKEN),
                    Some("application/json"),
                    &[],
                )
                .await
                .unwrap();
                assert_eq!(
                    r.status,
                    200,
                    "{ctx} Maintainer OPTIMIZE failed: {}",
                    r.text()
                );
            }
            5 => {
                // TRUNCATE TABLE via Writer (clears current rowset, preserves prior snapshots)
                let r = http_post_json(
                    http_addr,
                    "/api/v1/query",
                    &json!({
                        "sql": format!("TRUNCATE TABLE {table_fq}"),
                        "wait_ms": 5000
                    }),
                    Some(WRITER_TOKEN),
                    Some("application/json"),
                    &[],
                )
                .await
                .unwrap();
                assert_eq!(r.status, 200, "{ctx} TRUNCATE failed: {}", r.text());
                model.clear();
            }
            _ => unreachable!(),
        }

        // Record snapshot & verify exact rowset across HTTP /query, HTTP /jobs (distributed),
        // and PGWire Extended (sandbox_deny_local).
        let snap_id = latest_snapshot_id(http_addr, table_fq).await;
        if snapshots.last().is_none_or(|(prev, _)| *prev != snap_id) {
            snapshots.push((snap_id, model.clone()));
        }
        assert_table_matches_model(http_addr, &mut pg_reader, &select_cur, &model, &ctx).await;

        // Time-Travel parity: pick an earlier snapshot and verify AT (VERSION => snap) matches
        // its recorded historical model across HTTP /query, HTTP /jobs, and PGWire Extended!
        if snapshots.len() >= 2 {
            let pick_idx = rng.usize(snapshots.len() - 1);
            let (hist_snap, hist_model) = &snapshots[pick_idx];
            let tt_sql = format!(
                "SELECT id, region, tag, CAST(amount AS VARCHAR) AS amt \
                 FROM {table_fq} AT (VERSION => {hist_snap}) ORDER BY id"
            );
            assert_table_matches_model(
                http_addr,
                &mut pg_reader,
                &tt_sql,
                hist_model,
                &format!("{ctx} time_travel(snap={hist_snap})"),
            )
            .await;
        }
    }

    // Run zero-trust security & sandbox denial assertions on the live table.
    verify_zero_trust_denials(
        http_addr,
        pg_addr,
        &mut pg_reader,
        &mut pg_maint,
        table_fq,
        outside_csv,
    )
    .await;
}
