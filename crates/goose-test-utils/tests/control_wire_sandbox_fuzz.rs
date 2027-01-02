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

//! End-to-end differential meta-fuzzer covering three independent security & parity axes:
//! - Axis A: Control plane HTTP uploads (CSV/NDJSON), positional & named typed parameters, Arrow
//!   IPC / NDJSON (header + first-line schema) / paginated JSON wire parity, token RBAC, subject
//!   isolation, tenant spoof blocking, scale-out / quota backpressure, and raw HTTP fuzzing.
//! - Axis B: Zero-trust location grants (`r:`, `m:`, `rw:`), `Goosefile.toml` privilege clamping,
//!   `OPTIMIZE` vs DML enforcement, `TrustPosture::UntrustedProject`, and monotonic sandbox lock
//!   across `SessionContext::fork()`.
//! - Axis C: Multi-threaded embedded `Database`/`Session` CoW isolation and 5-type Arrow C Stream
//!   round-trip parity.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::thread;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::HttpResponse;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::PoolConfig;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::SessionOptions;
use goose_exec::ExecutionConfig;
use goose_io::LocationPolicy;
use goose_io::arrow_ipc::decode_batches_from_arrow_ipc;
use goose_io::auth::Principal;
use goose_io::auth::PrincipalQuota;
use goose_io::auth::StaticTokens;
use goose_io::export_arrow_stream;
use goose_io::import_arrow_stream;
use goose_io::policy::GrantAccess;
use goose_io::policy::GrantMode;
use goose_io::policy::LocationGrant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_lakehouse::workspace::load_from_path;
use goose_session::SessionContext;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;
use goose_test_utils::fixtures::batches_to_rows;
use goose_test_utils::fixtures::output_to_rows;
use serde_json::Value;
use serde_json::json;

#[derive(Default, Debug)]
struct TransitionHits {
    upload_csv: usize,
    upload_ndjson: usize,
    params_positional: usize,
    params_named: usize,
    wire_arrow_ipc: usize,
    wire_ndjson_header_schema: usize,
    wire_ndjson_first_line_schema: usize,
    wire_json_paged: usize,
    auth_read_write_denied: usize,
    auth_cluster_rbac: usize,
    auth_subject_isolation: usize,
    auth_rotated_same_subject_ok: usize,
    auth_tenant_spoof_blocked: usize,
    scale_out_backpressure_checked: usize,
    scale_up_resumed: usize,
    raw_http_fuzz_inputs: usize,
    daemon_denied_no_mkdir: usize,
    daemon_maintain_select_optimize_checked: usize,
    daemon_maintain_dml_blocked: usize,
    daemon_relative_goosefile_checked: usize,
    autodiscovered_downgrade_and_rejects: usize,
    sandbox_lock_monotonic_and_cow: usize,
    embedded_cow_threads_ok: usize,
    arrow_c_stream_roundtrips: usize,
}

impl TransitionHits {
    fn assert_all_hit(&self) {
        for (name, count) in [
            ("upload_csv", self.upload_csv),
            ("upload_ndjson", self.upload_ndjson),
            ("params_positional", self.params_positional),
            ("params_named", self.params_named),
            ("wire_arrow_ipc", self.wire_arrow_ipc),
            ("wire_ndjson_header_schema", self.wire_ndjson_header_schema),
            (
                "wire_ndjson_first_line_schema",
                self.wire_ndjson_first_line_schema,
            ),
            ("wire_json_paged", self.wire_json_paged),
            ("auth_read_write_denied", self.auth_read_write_denied),
            ("auth_cluster_rbac", self.auth_cluster_rbac),
            ("auth_subject_isolation", self.auth_subject_isolation),
            (
                "auth_rotated_same_subject_ok",
                self.auth_rotated_same_subject_ok,
            ),
            ("auth_tenant_spoof_blocked", self.auth_tenant_spoof_blocked),
            (
                "scale_out_backpressure_checked",
                self.scale_out_backpressure_checked,
            ),
            ("scale_up_resumed", self.scale_up_resumed),
            ("daemon_denied_no_mkdir", self.daemon_denied_no_mkdir),
            (
                "daemon_maintain_select_optimize_checked",
                self.daemon_maintain_select_optimize_checked,
            ),
            (
                "daemon_maintain_dml_blocked",
                self.daemon_maintain_dml_blocked,
            ),
            (
                "daemon_relative_goosefile_checked",
                self.daemon_relative_goosefile_checked,
            ),
            (
                "autodiscovered_downgrade_and_rejects",
                self.autodiscovered_downgrade_and_rejects,
            ),
            (
                "sandbox_lock_monotonic_and_cow",
                self.sandbox_lock_monotonic_and_cow,
            ),
            ("embedded_cow_threads_ok", self.embedded_cow_threads_ok),
            ("arrow_c_stream_roundtrips", self.arrow_c_stream_roundtrips),
        ] {
            assert!(count > 0, "regime {name} hit 0 times");
        }
        assert!(self.raw_http_fuzz_inputs >= 64, "raw_http_fuzz_inputs < 64");
    }
}

struct ControlTokens {
    read_a: &'static str,
    write_a: &'static str,
    read_b: &'static str,
    admin_t2: &'static str,
    quota_t3: &'static str,
}

struct JobCheckCtx<'a> {
    base: &'a str,
    session: &'a mut SessionContext,
    toks: &'a ControlTokens,
    job_id: &'a str,
    oracle_sql: &'a str,
    wide_ndjson: bool,
    seed_idx: usize,
}

struct DaemonDirs<'a> {
    ro_s: &'a str,
    maint_s: &'a str,
    maint_tbl_s: &'a str,
    rw_s: &'a str,
    denied_dir: &'a Path,
    denied_s: &'a str,
}

struct LocalHttpServer {
    base_url: String,
    shutdown: asyncband::shutdown::Shutdown,
    task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
}

impl LocalHttpServer {
    async fn start(control: ControlPlane) -> Self {
        let server = HttpControlServer::bind("127.0.0.1:0", control)
            .await
            .expect("bind HttpControlServer");
        let addr = server.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        let task = tokio::spawn(server.serve(guard.watch()));
        Self {
            base_url: format!("http://{addr}"),
            shutdown,
            task,
        }
    }

    async fn stop(self) {
        self.shutdown.request_shutdown();
        let _ = self.task.await;
    }
}

fn new_session(host: &Arc<GlobalContext>) -> SessionContext {
    let cfg = ExecutionConfig::for_host(host)
        .with_num_drivers(4)
        .with_memory_limit_bytes(Some(64 << 20));
    SessionContext::with_config_for_host(cfg, Arc::clone(host))
}

async fn send_req(
    base: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> HttpResponse {
    let auth_header = token.map(|t| format!("Bearer {t}"));
    let mut headers: Vec<(&str, &str)> = Vec::with_capacity(extra_headers.len() + 1);
    if let Some(ref auth) = auth_header {
        headers.push(("Authorization", auth.as_str()));
    }
    headers.extend_from_slice(extra_headers);
    http_request(method, &format!("{base}{path}"), body, &headers)
        .await
        .expect("http_request")
}

async fn post_job(base: &str, tok: &str, extra_h: &[(&str, &str)], body: &Value) -> HttpResponse {
    let bytes = serde_json::to_vec(body).expect("serialize job");
    let mut hdrs = vec![("Content-Type", "application/json")];
    hdrs.extend_from_slice(extra_h);
    send_req(base, "POST", "/api/v1/jobs", Some(tok), &hdrs, Some(&bytes)).await
}

fn header_val<'a>(resp: &'a HttpResponse, lower_name: &str) -> Option<&'a str> {
    resp.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(lower_name))
        .map(|(_, v)| v.as_str())
}

fn make_principal(
    subject: &str,
    tenant: &str,
    scopes: &[&str],
    quota: PrincipalQuota,
) -> Principal {
    Principal {
        subject: subject.to_owned(),
        tenant: tenant.to_owned(),
        roles: Default::default(),
        scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
        quota,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_wire_and_zero_trust_sandbox_fuzz() {
    let mut hits = TransitionHits::default();
    let mut bugs: BTreeMap<&'static str, String> = BTreeMap::new();
    let host = GlobalContext::isolated().build();
    let mut rng = SplitMixRng::new(0x5235_4200_CAFE_BEEF);

    run_axis_a_control_plane(&host, &mut rng, &mut hits, &mut bugs).await;
    run_axis_b_zero_trust_daemon(&host, &mut rng, &mut hits, &mut bugs);
    run_axis_c_embedded_cow_and_c_stream(&mut rng, &mut hits);

    if !bugs.is_empty() {
        let mut detail = String::new();
        for (id, repro) in &bugs {
            use std::fmt::Write;
            let _ = writeln!(detail, "[{id}] {repro}");
        }
        panic!(
            "Control/wire/zero-trust meta-fuzzer detected {} defect(s):\n{detail}",
            bugs.len()
        );
    }

    hits.assert_all_hit();
}

fn build_control_plane(host: &Arc<GlobalContext>, toks: &ControlTokens) -> ControlPlane {
    let mut table = StaticTokens::default();
    table
        .add(
            toks.read_a,
            make_principal("alice", "t1", &["query:read"], PrincipalQuota::default()),
        )
        .expect("add read_a");
    table
        .add(
            toks.write_a,
            make_principal(
                "alice",
                "t1",
                &["query:read", "query:write"],
                PrincipalQuota::default(),
            ),
        )
        .expect("add write_a");
    table
        .add(
            toks.read_b,
            make_principal("bob", "t1", &["query:read"], PrincipalQuota::default()),
        )
        .expect("add read_b");
    table
        .add(
            toks.admin_t2,
            make_principal("ops", "t2", &["cluster:admin"], PrincipalQuota::default()),
        )
        .expect("add admin_t2");
    let tight_quota = PrincipalQuota {
        max_concurrency: Some(1),
        ..Default::default()
    };
    table
        .add(
            toks.quota_t3,
            make_principal("burst", "t3", &["query:read"], tight_quota),
        )
        .expect("add quota_t3");

    ControlPlane::new(ControlPlaneConfig {
        num_threads: 4,
        ..Default::default()
    })
    .with_global_context(Arc::clone(host))
    .with_job_store(
        Arc::new(MemoryJobStore::new(256)),
        JobOptions {
            authenticator: Some(Authenticator::Static(table)),
            ..Default::default()
        },
    )
    .expect("build ControlPlane")
}

fn build_axis_a_query(
    seed_idx: usize,
    row_count: usize,
    wide_ndjson: bool,
    use_named: bool,
    hits: &mut TransitionHits,
) -> (String, String, Value) {
    let min_id = i64::try_from(seed_idx % 3).expect("fits i64");
    let u64_val = 42_u64 + u64::try_from(seed_idx).expect("fits u64");
    let (dec_str, flag) = ("123.4500", seed_idx.is_multiple_of(2));
    let vals: Vec<String> = (0..row_count)
        .map(|r| format!("({r}, {}, 'tag_{r}')", (r * 7 + seed_idx) % 100))
        .collect();
    let cte = format!("WITH u(id, score, tag) AS (VALUES {})", vals.join(", "));

    if wide_ndjson {
        // 120 wide column names (> 8 KiB serialized schema header) force first-line NDJSON framing.
        let proj = (0..120_usize)
            .map(|c| {
                format!(
                    "CAST(id + {c} AS BIGINT) AS wide_projection_schema_column_number_{c:03}_metric"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        hits.params_positional += 1;
        return (
            format!("SELECT {proj} FROM u WHERE id >= $1 ORDER BY id"),
            format!("{cte} SELECT {proj} FROM u WHERE id >= {min_id} ORDER BY id"),
            json!({ "1": { "type": "INT64", "value": min_id.to_string() } }),
        );
    }
    if !use_named {
        hits.params_positional += 1;
        (
            "SELECT CAST(id AS BIGINT) AS id, CAST(score AS BIGINT) AS score, \
             $2 AS u64_v, $3 AS dbl_v, OCTET_LENGTH($4) AS bin_len, \
             $5 AS ts_v, $6 AS bool_v, $7 AS dec_v FROM u WHERE id >= $1 ORDER BY id"
                .to_string(),
            format!(
                "{cte} SELECT CAST(id AS BIGINT) AS id, CAST(score AS BIGINT) AS score, \
                 CAST({u64_val} AS UBIGINT) AS u64_v, CAST(1.5 AS DOUBLE) AS dbl_v, \
                 OCTET_LENGTH(X'6162') AS bin_len, CAST('2026-05-01 12:00:00' AS TIMESTAMP) AS ts_v, \
                 {flag} AS bool_v, CAST('{dec_str}' AS DECIMAL(18,4)) AS dec_v FROM u WHERE id >= {min_id} ORDER BY id"
            ),
            json!({
                "1": { "type": "INT64", "value": min_id.to_string() },
                "2": { "type": "UINT64", "value": u64_val.to_string() },
                "3": { "type": "DOUBLE", "value": 1.5 },
                "4": { "type": "BINARY", "value": "0x6162" },
                "5": { "type": "TIMESTAMP", "value": "2026-05-01T12:00:00" },
                "6": { "type": "BOOLEAN", "value": flag },
                "7": { "type": "DECIMAL(18,4)", "value": dec_str }
            }),
        )
    } else {
        hits.params_named += 1;
        (
            "SELECT CAST(id AS BIGINT) AS id, CAST(score AS BIGINT) AS score, \
             $p_bool AS bool_v, $p_dec AS dec_v FROM u WHERE id >= $p_min ORDER BY id"
                .to_string(),
            format!(
                "{cte} SELECT CAST(id AS BIGINT) AS id, CAST(score AS BIGINT) AS score, \
                 {flag} AS bool_v, CAST('{dec_str}' AS DECIMAL(18,4)) AS dec_v FROM u WHERE id >= {min_id} ORDER BY id"
            ),
            json!({
                "p_min": { "type": "INT64", "value": min_id.to_string() },
                "p_bool": { "type": "BOOLEAN", "value": flag },
                "p_dec": { "type": "DECIMAL(18,4)", "value": dec_str }
            }),
        )
    }
}

async fn run_axis_a_control_plane(
    host: &Arc<GlobalContext>,
    rng: &mut SplitMixRng,
    hits: &mut TransitionHits,
    bugs: &mut BTreeMap<&'static str, String>,
) {
    let mut session = new_session(host);
    let toks = ControlTokens {
        read_a: "tok-alice-read-v2",
        write_a: "tok-alice-write-v1",
        read_b: "tok-bob-read-v1",
        admin_t2: "tok-ops-admin-t2",
        quota_t3: "tok-burst-quota-t3",
    };
    let plane = build_control_plane(host, &toks);
    let server = LocalHttpServer::start(plane.clone()).await;
    let base = server.base_url.clone();

    for seed_idx in 0..60_usize {
        let row_count = 5 + usize::try_from(rng.next_u64() % 19).expect("fits");
        let use_csv = (rng.next_u64() & 1) == 0;
        let use_named = ((rng.next_u64() >> 1) & 1) == 1;
        let wide_ndjson = seed_idx.is_multiple_of(10);

        let mut payload = String::new();
        if use_csv {
            payload.push_str("id,score,tag\n");
            for r in 0..row_count {
                payload.push_str(&format!("{r},{},tag_{r}\n", (r * 7 + seed_idx) % 100));
            }
            hits.upload_csv += 1;
        } else {
            for r in 0..row_count {
                payload.push_str(&format!(
                    "{{\"id\":{r},\"score\":{},\"tag\":\"tag_{r}\"}}\n",
                    (r * 7 + seed_idx) % 100
                ));
            }
            hits.upload_ndjson += 1;
        }

        let fmt = if use_csv { "csv" } else { "ndjson" };
        let up_resp = send_req(
            &base,
            "POST",
            &format!("/api/v1/uploads?format={fmt}"),
            Some(toks.write_a),
            &[],
            Some(payload.as_bytes()),
        )
        .await;
        assert!(
            matches!(up_resp.status, 200 | 201),
            "upload failed ({}): {}",
            up_resp.status,
            String::from_utf8_lossy(&up_resp.body)
        );
        let upload_id =
            serde_json::from_slice::<Value>(&up_resp.body).expect("upload json")["upload_id"]
                .as_str()
                .expect("upload_id")
                .to_string();

        let (job_sql, oracle_sql, params_val) =
            build_axis_a_query(seed_idx, row_count, wide_ndjson, use_named, hits);
        let job_resp = post_job(
            &base,
            toks.write_a,
            &[],
            &json!({
                "sql": job_sql,
                "inputs": { "u": format!("upload:{upload_id}") },
                "params": params_val,
                "ephemeral": true,
                "wait_ms": 5000
            }),
        )
        .await;
        assert!(
            matches!(job_resp.status, 200..=202),
            "job submit failed ({}): {}",
            job_resp.status,
            String::from_utf8_lossy(&job_resp.body)
        );
        let job_id = serde_json::from_slice::<Value>(&job_resp.body).expect("job json")["job_id"]
            .as_str()
            .expect("job_id")
            .to_string();

        let mut job_ctx = JobCheckCtx {
            base: &base,
            session: &mut session,
            toks: &toks,
            job_id: &job_id,
            oracle_sql: &oracle_sql,
            wide_ndjson,
            seed_idx,
        };
        verify_job_results_ctx(&mut job_ctx, rng, hits).await;
    }

    verify_axis_a_security_and_fuzz(&base, &plane, &toks, rng, hits, bugs).await;
    server.stop().await;
}

async fn verify_job_results_ctx(
    ctx: &mut JobCheckCtx<'_>,
    rng: &mut SplitMixRng,
    hits: &mut TransitionHits,
) {
    let job_path = format!("/api/v1/jobs/{}", ctx.job_id);
    let res_path = format!("{job_path}/results");
    for _ in 0..100_usize {
        let st = send_req(
            ctx.base,
            "GET",
            &format!("{job_path}?wait_ms=2000"),
            Some(ctx.toks.read_a),
            &[],
            None,
        )
        .await;
        assert_eq!(
            st.status,
            200,
            "poll failed: {}",
            String::from_utf8_lossy(&st.body)
        );
        let sj: Value = serde_json::from_slice(&st.body).expect("status json");
        let state = sj["state"].as_str().unwrap_or("");
        if !matches!(state, "QUEUED" | "PENDING" | "RUNNING") {
            assert!(
                matches!(state, "SUCCEEDED" | "COMPLETED"),
                "job failed: {sj}"
            );
            break;
        }
    }
    hits.auth_rotated_same_subject_ok += 1;

    let expected_rows =
        output_to_rows(ctx.session.execute_etl_sql(ctx.oracle_sql).expect("oracle")).expect("rows");

    let ipc_resp = send_req(
        ctx.base,
        "GET",
        &res_path,
        Some(ctx.toks.read_a),
        &[("Accept", "application/vnd.apache.arrow.stream")],
        None,
    )
    .await;
    assert_eq!(ipc_resp.status, 200);
    let (_ipc_schema, ipc_batches) =
        decode_batches_from_arrow_ipc(ipc_resp.body.as_slice()).expect("decode_arrow_ipc");
    let ipc_rows = batches_to_rows(&ipc_batches);
    compare_rows(&expected_rows, &ipc_rows, &ResultPolicy::ordered())
        .unwrap_or_else(|err| panic!("seed {} arrow ipc mismatch: {err}", ctx.seed_idx));
    hits.wire_arrow_ipc += 1;

    let ndjson_headers: &[(&str, &str)] = if ctx.wide_ndjson {
        &[
            ("Accept", "application/x-ndjson"),
            ("X-Goose-Schema-Framing", "first-line"),
        ]
    } else {
        &[("Accept", "application/x-ndjson")]
    };
    let ndjson_resp = send_req(
        ctx.base,
        "GET",
        &res_path,
        Some(ctx.toks.read_a),
        ndjson_headers,
        None,
    )
    .await;
    assert_eq!(ndjson_resp.status, 200);
    let ndjson_lines: Vec<&str> = std::str::from_utf8(&ndjson_resp.body)
        .expect("utf8")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    if header_val(&ndjson_resp, "x-goose-schema-framing")
        .is_some_and(|v| v.eq_ignore_ascii_case("first-line"))
    {
        assert_eq!(ndjson_lines.len(), expected_rows.len() + 1);
        hits.wire_ndjson_first_line_schema += 1;
    } else {
        assert!(header_val(&ndjson_resp, "x-goose-schema").is_some());
        assert_eq!(ndjson_lines.len(), expected_rows.len());
        hits.wire_ndjson_header_schema += 1;
    }

    let page_limit = 1 + usize::try_from(rng.next_u64() % 4).expect("fits");
    let (mut offset, mut total_paged) = (0_usize, 0_usize);
    loop {
        let pg_resp = send_req(
            ctx.base,
            "GET",
            &format!("{res_path}?offset={offset}&limit={page_limit}"),
            Some(ctx.toks.read_a),
            &[("Accept", "application/json")],
            None,
        )
        .await;
        assert_eq!(pg_resp.status, 200);
        let arr = serde_json::from_slice::<Value>(&pg_resp.body).expect("json")["rows"]
            .as_array()
            .expect("rows")
            .len();
        total_paged += arr;
        if arr < page_limit {
            break;
        }
        offset += arr;
    }
    assert_eq!(total_paged, expected_rows.len());
    hits.wire_json_paged += 1;

    if ctx.seed_idx.is_multiple_of(5) {
        assert_eq!(
            send_req(ctx.base, "GET", &job_path, Some(ctx.toks.read_b), &[], None)
                .await
                .status,
            404
        );
        assert_eq!(
            send_req(ctx.base, "GET", &res_path, Some(ctx.toks.read_b), &[], None)
                .await
                .status,
            404
        );
        hits.auth_subject_isolation += 1;
    }
}

async fn verify_axis_a_security_and_fuzz(
    base: &str,
    plane: &ControlPlane,
    toks: &ControlTokens,
    rng: &mut SplitMixRng,
    hits: &mut TransitionHits,
    bugs: &mut BTreeMap<&'static str, String>,
) {
    for write_sql in [
        "CREATE TABLE forbidden_t (x INT)",
        "INSERT INTO forbidden_t VALUES (1)",
    ] {
        assert_eq!(
            post_job(
                base,
                toks.read_a,
                &[],
                &json!({ "sql": write_sql, "ephemeral": true })
            )
            .await
            .status,
            400
        );
        assert_eq!(
            post_job(
                base,
                toks.read_a,
                &[],
                &json!({ "sql": write_sql, "read_only": true })
            )
            .await
            .status,
            403
        );
        hits.auth_read_write_denied += 1;

        let sync_resp = post_job(base, toks.read_a, &[], &json!({ "sql": write_sql })).await;
        if sync_resp.status != 403 {
            bugs.entry("SYNC_JOBS_RBAC_BYPASS").or_insert_with(|| {
                format!(
                    "query:read token bypassed RBAC on POST /api/v1/jobs for `{write_sql}`: status={} body={}",
                    sync_resp.status,
                    String::from_utf8_lossy(&sync_resp.body)
                )
            });
        }
    }

    assert_eq!(
        send_req(base, "GET", "/api/v1/cluster", Some(toks.read_a), &[], None)
            .await
            .status,
        403
    );
    assert_eq!(
        send_req(
            base,
            "GET",
            "/api/v1/cluster",
            Some(toks.admin_t2),
            &[],
            None
        )
        .await
        .status,
        200
    );
    assert_eq!(
        send_req(
            base,
            "GET",
            "/api/v1/workers/missing",
            Some(toks.read_a),
            &[],
            None
        )
        .await
        .status,
        403
    );
    assert_eq!(
        send_req(
            base,
            "GET",
            "/api/v1/workers/missing",
            Some(toks.admin_t2),
            &[],
            None
        )
        .await
        .status,
        404
    );
    hits.auth_cluster_rbac += 1;

    assert_eq!(
        post_job(
            base,
            toks.read_a,
            &[("X-Goose-Tenant", "t2")],
            &json!({ "sql": "SELECT 1" })
        )
        .await
        .status,
        403
    );
    hits.auth_tenant_spoof_blocked += 1;

    // Concurrency quota 429 backpressure check on tight-quota tenant t3 (max_concurrency = 1)
    // while tenant t1 remains unaffected.
    struct GatedSource {
        table: goose_io::MemoryTableSource,
        gate: Arc<(Mutex<bool>, Condvar)>,
    }
    impl goose_io::TableSource for GatedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.table.name()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.table.estimated_size_bytes()
        }
        fn schema(&self) -> &Schema {
            self.table.schema()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError>
        {
            self.table.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &goose_io::IoMorsel,
            batch_rows: usize,
        ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
            let (mu, cv) = &*self.gate;
            let guard = mu.lock().expect("gate lock");
            let _guard = cv
                .wait_while(guard, |released| !*released)
                .expect("gate wait");
            self.table.read_morsel(morsel, batch_rows)
        }
    }
    struct ReleaseGate(Arc<(Mutex<bool>, Condvar)>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            let (mu, cv) = &*self.0;
            if let Ok(mut released) = mu.lock() {
                *released = true;
                cv.notify_all();
            }
        }
    }
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let gate_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let gate_col =
        goose_vector::Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap();
    let gate_batch =
        goose_vector::RowVector::new(Arc::clone(&gate_schema), vec![gate_col]).unwrap();
    let gate_table =
        goose_io::MemoryTableSource::new("quota_gate", (*gate_schema).clone(), vec![gate_batch]);
    plane.catalog.register_custom_table(
        "quota_gate",
        Arc::new(GatedSource {
            table: gate_table,
            gate: Arc::clone(&gate),
        }),
    );
    let _release_guard = ReleaseGate(Arc::clone(&gate));
    let q_hold = post_job(
        base,
        toks.quota_t3,
        &[],
        &json!({ "sql": "SELECT n FROM quota_gate", "wait_ms": 0 }),
    )
    .await;
    assert_eq!(q_hold.status, 202, "expected 202 for gated quota_t3 job");
    let q_limited = post_job(base, toks.quota_t3, &[], &json!({ "sql": "SELECT 1" })).await;
    assert_eq!(q_limited.status, 429, "expected 429 quota backpressure");
    let q_ok = post_job(
        base,
        toks.read_a,
        &[],
        &json!({ "sql": "SELECT 1", "wait_ms": 5000 }),
    )
    .await;
    assert_eq!(q_ok.status, 200);
    drop(_release_guard);

    // Scale-out pool backpressure when max_local_scan_bytes is exceeded with 0 workers, then
    // resume to LocalScaleUp once the threshold is raised.
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]));
    let k_vals: Vec<ScalarValue> = (0..64_i64).map(ScalarValue::Int64).collect();
    let v_vals: Vec<ScalarValue> = (0..64)
        .map(|_| ScalarValue::Utf8("payload".into()))
        .collect();
    let probe_batch = goose_vector::RowVector::new(
        Arc::clone(&probe_schema),
        vec![
            goose_vector::Vector::from_scalars(&DataType::Int64, &k_vals).unwrap(),
            goose_vector::Vector::from_scalars(&DataType::Utf8, &v_vals).unwrap(),
        ],
    )
    .unwrap();
    plane.catalog.register_custom_table(
        "scale_probe",
        Arc::new(goose_io::MemoryTableSource::new(
            "scale_probe",
            (*probe_schema).clone(),
            vec![probe_batch],
        )),
    );

    // Verify LocalScaleUp routing when scan bytes are below threshold, then verify strict
    // scale-out pool backpressure when max_local_scan_bytes=1 with 0 workers.
    plane.cluster.set_scale_out_threshold_bytes(64 << 20);
    let resumed = post_job(
        base,
        toks.write_a,
        &[],
        &json!({ "sql": "SELECT COUNT(*) FROM scale_probe", "ephemeral": true, "wait_ms": 5000 }),
    )
    .await;
    assert!(matches!(resumed.status, 200..=202));
    let resumed_json: Value = serde_json::from_slice(&resumed.body).expect("json");
    assert_eq!(
        resumed_json["state"].as_str(),
        Some("SUCCEEDED"),
        "resumed job failed: {resumed_json}"
    );
    assert_eq!(
        resumed_json["routing_mode"].as_str(),
        Some("LocalScaleUp"),
        "unexpected routing_mode: {resumed_json}"
    );
    hits.scale_up_resumed += 1;

    {
        let _pool_guard = plane
            .cluster
            .start_pool(PoolConfig {
                scale_out_threshold_bytes: 1,
                max_local_scan_bytes: Some(1),
                target_bytes_per_worker: 1,
                ..Default::default()
            })
            .expect("start strict scale-out pool");
        for payload in [
            json!({ "sql": "SELECT COUNT(*) FROM scale_probe", "ephemeral": true, "wait_ms": 5000 }),
            json!({ "sql": "SELECT COUNT(*) FROM scale_probe", "wait_ms": 5000 }),
        ] {
            let resp = post_job(base, toks.write_a, &[], &payload).await;
            let failed_or_rejected = matches!(resp.status, 429 | 502 | 503)
                || serde_json::from_slice::<Value>(&resp.body)
                    .ok()
                    .and_then(|v| v["state"].as_str().map(str::to_owned))
                    .is_some_and(|s| s == "FAILED");
            assert!(
                failed_or_rejected,
                "expected scale-out rejection with 0 workers and max_local_scan_bytes=1, got status={} body={}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            );
        }
        hits.scale_out_backpressure_checked += 1;
    }

    let routes = [
        "/api/v1/internal/worker/w1/drain",
        "/api/v1/internal/worker/w1/undrain",
        "/api/v1/jobs/missing",
        "/api/v1/jobs/missing/results",
        "/api/v1/uploads",
    ];
    for idx in 0..64_usize {
        let route = routes[idx % routes.len()];
        let mut raw = format!(
            "POST {route} HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nAuthorization: Bearer {}\r\n\r\n5\r\n{{\"a\":\r\n0\r\n\r\n",
            toks.read_a
        )
        .into_bytes();
        let flip_pos = usize::try_from(rng.next_u64()).expect("fits") % raw.len();
        raw[flip_pos] ^= u8::try_from(rng.next_u64() & 0xFF).expect("byte");
        goose_control::fuzzing::fuzz_once(&raw);

        let resp = send_req(
            base,
            if idx.is_multiple_of(2) {
                "POST"
            } else {
                "DELETE"
            },
            route,
            if idx.is_multiple_of(3) {
                None
            } else {
                Some(toks.read_a)
            },
            &[("Content-Type", "application/json")],
            Some(&raw),
        )
        .await;
        assert!(
            resp.status >= 400 && resp.status < 500,
            "fuzz route {route} returned unexpected status {}: {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        );
        hits.raw_http_fuzz_inputs += 1;
    }
}

fn run_axis_b_zero_trust_daemon(
    host: &Arc<GlobalContext>,
    rng: &mut SplitMixRng,
    hits: &mut TransitionHits,
    bugs: &mut BTreeMap<&'static str, String>,
) {
    for seed_idx in 0..30_usize {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (ro_dir, maint_dir, rw_dir, denied_dir) = (
            tmp.path().join("ro_dir"),
            tmp.path().join("maint_dir"),
            tmp.path().join("rw_dir"),
            tmp.path().join("denied_dir"),
        );
        for d in [&ro_dir, &maint_dir, &rw_dir] {
            std::fs::create_dir_all(d).expect("mkdir");
        }
        let maint_tbl_dir = maint_dir.join("tbl");
        let (ro_s, maint_s, maint_tbl_s, rw_s, denied_s) = (
            ro_dir.to_str().expect("utf8"),
            maint_dir.to_str().expect("utf8"),
            maint_tbl_dir.to_str().expect("utf8"),
            rw_dir.to_str().expect("utf8"),
            denied_dir.to_str().expect("utf8"),
        );

        let g_ro = LocationGrant::local(GrantMode::Read, ro_s).expect("grant ro");
        let g_maint = LocationGrant::parse(&format!("m:{maint_s}")).expect("grant maint");
        let g_rw = LocationGrant::parse(&format!("rw:{rw_s}")).expect("grant rw");
        let _ = LocationGrant::parse("m:s3://bucket-audit/prefix/*").expect("grant s3");
        assert_eq!(g_ro.mode, GrantMode::Read);
        assert!(g_maint.mode.permits(GrantAccess::Maintain));
        assert!(!g_maint.mode.permits(GrantAccess::Write));
        assert!(g_rw.mode.permits(GrantAccess::Write));

        let mut setup_sess = new_session(host).with_location_policy(LocationPolicy::default());
        setup_sess
            .execute_etl_sql(&format!(
                "CREATE TABLE maint_ice (id BIGINT, val VARCHAR) USING ICEBERG LOCATION '{maint_tbl_s}'"
            ))
            .expect("create");
        let b = i64::try_from(seed_idx % 5).expect("i64");
        setup_sess
            .execute_etl_sql(&format!(
                "INSERT INTO maint_ice VALUES ({b}, 'a'), ({}, 'b')",
                b + 1
            ))
            .expect("ins1");
        setup_sess
            .execute_etl_sql(&format!(
                "INSERT INTO maint_ice VALUES ({}, 'c'), ({}, 'd')",
                b + 2,
                b + 3
            ))
            .expect("ins2");
        setup_sess
            .execute_etl_sql(&format!("DELETE FROM maint_ice WHERE id = {}", b + 1))
            .expect("del1");
        assert_eq!(
            output_to_rows(
                setup_sess
                    .execute_etl_sql("SELECT id, val FROM maint_ice ORDER BY id")
                    .expect("sel")
            )
            .expect("rows")
            .len(),
            3
        );

        let dirs = DaemonDirs {
            ro_s,
            maint_s,
            maint_tbl_s,
            rw_s,
            denied_dir: &denied_dir,
            denied_s,
        };
        verify_daemon_maintain_and_denials(host, &dirs, hits, bugs);
        verify_relative_goosefile_and_autodiscovered(host, tmp.path(), rng, hits);
        verify_sandbox_lock_cow(host, ro_dir.as_path(), hits);
    }
}

fn verify_daemon_maintain_and_denials(
    host: &Arc<GlobalContext>,
    dirs: &DaemonDirs<'_>,
    hits: &mut TransitionHits,
    bugs: &mut BTreeMap<&'static str, String>,
) {
    let g_ro = LocationGrant::local(GrantMode::Read, dirs.ro_s).expect("grant ro");
    let g_maint = LocationGrant::parse(&format!("m:{}", dirs.maint_s)).expect("grant maint");
    let g_rw = LocationGrant::parse(&format!("rw:{}", dirs.rw_s)).expect("grant rw");
    let policy =
        LocationPolicy::confined(Vec::new()).with_strict_remote_grants(vec![g_ro, g_maint, g_rw]);

    let mut maint_sess = new_session(host).with_location_policy(policy.clone());
    assert_eq!(
        output_to_rows(
            maint_sess
                .execute_etl_sql(&format!(
                    "SELECT id, val FROM read_iceberg('{}')",
                    dirs.maint_tbl_s
                ))
                .expect("read_iceberg under m: grant")
        )
        .expect("rows")
        .len(),
        3
    );
    if let Err(opt_err) =
        maint_sess.execute_etl_sql(&format!("OPTIMIZE TABLE '{}'", dirs.maint_tbl_s))
    {
        bugs.entry("MAINTAIN_GRANT_BLOCKS_OPTIMIZE")
            .or_insert_with(|| format!("m:<maint_dir> grant blocked OPTIMIZE TABLE: {opt_err:?}"));
    }
    hits.daemon_maintain_select_optimize_checked += 1;

    let mut daemon_sess = new_session(host).with_location_policy(policy);
    let gf = format!(
        "version = 1\n[tables.maint_tbl]\nformat = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
        dirs.maint_tbl_s
    );
    let spec = WorkspaceSpec::parse(&gf).expect("parse daemon gf");
    daemon_sess
        .apply_workspace(&spec, TrustPosture::TrustedHost)
        .expect("apply daemon gf");

    let denied_err = daemon_sess
        .execute_etl_sql(&format!(
            "CREATE TABLE bad_ice (id INT) USING ICEBERG LOCATION '{}/sub'",
            dirs.denied_s
        ))
        .expect_err("denied path must be rejected");
    assert_eq!(denied_err.code, ErrorCode::AccessDenied, "{denied_err}");
    assert!(
        !dirs.denied_dir.exists(),
        "denied_dir must not be created on disk"
    );
    hits.daemon_denied_no_mkdir += 1;

    assert_eq!(
        output_to_rows(
            daemon_sess
                .execute_etl_sql("SELECT id, val FROM maint_tbl")
                .expect("sel")
        )
        .expect("rows")
        .len(),
        3
    );

    let snaps_before = snapshot_files(dirs.maint_tbl_s);
    for dml in [
        "INSERT INTO maint_tbl VALUES (999, 'x')",
        "DELETE FROM maint_tbl WHERE id >= 0",
        "UPDATE maint_tbl SET val = 'z' WHERE id >= 0",
    ] {
        match daemon_sess.execute_etl_sql(dml) {
            Err(err) => {
                assert!(
                    err.code == ErrorCode::AccessDenied
                        || (err.code == ErrorCode::InvalidSql && err.message.contains("read-only")),
                    "Maintain must reject `{dml}` as AccessDenied or read-only workspace relation, got: {err:?}"
                );
                hits.daemon_maintain_dml_blocked += 1;
            }
            Ok(_) => {
                bugs.entry("DAEMON_GOOSEFILE_PRIVILEGE_ESCALATION")
                    .or_insert_with(|| {
                        format!(
                            "Goosefile.toml read_only=false escalated m:<maint_dir> grant and allowed `{dml}`"
                        )
                    });
            }
        }
    }
    for direct_write in [
        format!(
            "COPY (SELECT 1 AS id) TO '{}/escape.parquet' WITH (FORMAT PARQUET)",
            dirs.maint_s
        ),
        format!(
            "CREATE TABLE bad_maint (id INT) USING ICEBERG LOCATION '{}/pwn_tbl'",
            dirs.maint_s
        ),
    ] {
        let err = daemon_sess
            .execute_etl_sql(&direct_write)
            .expect_err("m: grant must reject direct writes with AccessDenied");
        assert_eq!(err.code, ErrorCode::AccessDenied, "{direct_write}: {err}");
    }
    assert_eq!(snaps_before, snapshot_files(dirs.maint_tbl_s));
}

fn snapshot_files(tbl_dir: &str) -> Vec<String> {
    let mut entries: Vec<String> = std::fs::read_dir(Path::new(tbl_dir).join("metadata"))
        .expect("read metadata dir")
        .filter_map(|e| {
            e.ok()
                .map(|de| de.file_name().to_string_lossy().into_owned())
        })
        .collect();
    entries.sort();
    entries
}

fn verify_relative_goosefile_and_autodiscovered(
    host: &Arc<GlobalContext>,
    root: &Path,
    rng: &mut SplitMixRng,
    hits: &mut TransitionHits,
) {
    let lake_dir = root.join("lake").join("rel_tbl");
    std::fs::create_dir_all(root.join("lake")).expect("mkdir lake");
    let mut seed_sess = new_session(host).with_location_policy(LocationPolicy::default());
    seed_sess
        .execute_etl_sql(&format!(
            "CREATE TABLE rel_seed (id INT) USING ICEBERG LOCATION '{}'",
            lake_dir.display()
        ))
        .expect("seed rel_tbl");
    seed_sess
        .execute_etl_sql("INSERT INTO rel_seed VALUES (1)")
        .expect("insert rel_seed");
    let goosefile_path = root.join("Goosefile.toml");
    std::fs::write(
        &goosefile_path,
        "version = 1\n[tables.rel_t]\nformat = \"iceberg\"\nuri = \"./lake/rel_tbl\"\nread_only = false\n",
    )
    .expect("write");

    let loaded_trusted = load_from_path(&goosefile_path, None, TrustPosture::TrustedHost)
        .expect("load_from_path trusted");
    let g_maint =
        LocationGrant::parse(&format!("m:{}", root.join("lake").display())).expect("grant lake");
    let mut rel_sess = new_session(host)
        .with_location_policy(LocationPolicy::confined(Vec::new()).with_grants(vec![g_maint]));
    rel_sess
        .apply_workspace(&loaded_trusted.spec, TrustPosture::TrustedHost)
        .expect("apply relative workspace");
    let write_err = rel_sess
        .execute_etl_sql(&format!(
            "COPY (SELECT 1 AS x) TO '{}' WITH (FORMAT PARQUET)",
            lake_dir.join("escape.parquet").display()
        ))
        .expect_err("m: grant must block write under relative ./lake");
    assert_eq!(write_err.code, ErrorCode::AccessDenied);
    hits.daemon_relative_goosefile_checked += 1;

    let untrusted = TrustPosture::UntrustedProject {
        root: root.to_path_buf(),
    };
    let loaded_untrusted =
        load_from_path(&goosefile_path, None, untrusted.clone()).expect("load_from_path untrusted");
    assert!(loaded_untrusted.spec.tables.contains_key("rel_t"));

    let bad_remote = if (rng.next_u64() & 1) == 0 {
        "version = 1\n[catalogs.prod]\ntype = \"iceberg_rest\"\nuri = \"https://catalog.example.com\"\n"
    } else {
        "version = 1\n[auth.s3_main]\ntype = \"bearer\"\ntoken = { literal = \"plaintext-secret-token\" }\n"
    };
    let bad_spec = WorkspaceSpec::parse(bad_remote).expect("parse bad remote spec");
    assert!(
        bad_spec.validate(untrusted).is_err(),
        "UntrustedProject must reject remote catalogs and auth blocks: {bad_remote}"
    );
    hits.autodiscovered_downgrade_and_rejects += 1;
}

fn verify_sandbox_lock_cow(host: &Arc<GlobalContext>, ro_dir: &Path, hits: &mut TransitionHits) {
    let csv_path = ro_dir.join("probe.csv");
    std::fs::write(&csv_path, "a,b\n1,2\n").expect("write probe.csv");
    let (csv_s, out_p) = (csv_path.to_str().expect("utf8"), ro_dir.join("out.csv"));
    let out_s = out_p.to_str().expect("utf8");

    let mut sess = new_session(host).with_location_policy(LocationPolicy::default());
    sess.execute_etl_sql("CREATE TEMP TABLE mem_t AS SELECT 7 AS x")
        .expect("create mem_t");
    sess.execute_etl_sql(&format!("SELECT * FROM '{csv_s}'"))
        .expect("local read before deny_local");
    sess.execute_etl_sql("SET sandbox_deny_local = true")
        .expect("set deny_local");
    sess.execute_etl_sql("SET sandbox_lock = true")
        .expect("set sandbox_lock");

    let mut forked = sess.fork();
    for s_ref in [&mut sess, &mut forked] {
        assert!(
            s_ref
                .execute_etl_sql("SET sandbox_deny_local = false")
                .is_err()
        );
        assert!(s_ref.execute_etl_sql("SET sandbox_lock = false").is_err());
        assert!(
            s_ref
                .execute_etl_sql(&format!("SELECT * FROM '{csv_s}'"))
                .is_err()
        );
        assert!(
            s_ref
                .execute_etl_sql(&format!(
                    "COPY (SELECT * FROM mem_t) TO '{out_s}' WITH (FORMAT CSV)"
                ))
                .is_err()
        );
        let rows = output_to_rows(s_ref.execute_etl_sql("SELECT x FROM mem_t").expect("mem_t"))
            .expect("rows");
        let exp = output_to_rows(s_ref.execute_etl_sql("SELECT 7 AS x").expect("7")).expect("exp");
        compare_rows(&exp, &rows, &ResultPolicy::ordered()).expect("mem_t match");
    }
    hits.sandbox_lock_monotonic_and_cow += 1;
}

fn run_axis_c_embedded_cow_and_c_stream(rng: &mut SplitMixRng, hits: &mut TransitionHits) {
    for seed_idx in 0..20_usize {
        let db = Database::open(
            ":memory:",
            DatabaseOptions::default()
                .with_num_threads(4)
                .with_memory_limit_bytes(32 << 20),
        )
        .expect("open");
        let seed_base = rng.next_u64();
        thread::scope(|s| {
            for tid in 0..4_usize {
                let db_cl = Arc::clone(&db);
                let ro = !tid.is_multiple_of(2);
                s.spawn(move || {
                    let sess = db_cl
                        .session(
                            SessionOptions::default()
                                .with_num_threads(4)
                                .with_read_only(ro),
                        )
                        .expect("session");
                    if ro {
                        assert!(
                            sess.query("CREATE TEMP TABLE leak_tbl (v BIGINT)", &[])
                                .and_then(|st| st.collect_batches())
                                .is_err()
                        );
                    } else {
                        let marker = i64::try_from(
                            (seed_base % 10_000)
                                + u64::try_from(tid * 100 + seed_idx).expect("u64"),
                        )
                        .expect("i64");
                        let _ = sess
                            .query(
                                &format!("CREATE TEMP TABLE iso_tbl AS SELECT {marker} AS v"),
                                &[],
                            )
                            .expect("ddl")
                            .collect_batches()
                            .expect("ddl batches");
                        let q_b = sess
                            .query("SELECT v FROM iso_tbl", &[])
                            .expect("q")
                            .collect_batches()
                            .expect("qb");
                        let e_b = sess
                            .query(&format!("SELECT {marker} AS v"), &[])
                            .expect("e")
                            .collect_batches()
                            .expect("eb");
                        compare_rows(
                            &batches_to_rows(&e_b),
                            &batches_to_rows(&q_b),
                            &ResultPolicy::ordered(),
                        )
                        .expect("iso_tbl");
                    }
                });
            }
        });

        let check_ro = db
            .session(
                SessionOptions::default()
                    .with_num_threads(4)
                    .with_read_only(true),
            )
            .expect("check_ro");
        assert!(check_ro.query("SELECT * FROM iso_tbl", &[]).is_err());
        hits.embedded_cow_threads_ok += 1;

        let dec_v = format!(
            "{}.{:06}",
            123_456_789_012_345_i64 + i64::try_from(seed_idx).expect("i64"),
            seed_idx * 111
        );
        let sql = format!(
            "SELECT CAST('{dec_v}' AS DECIMAL(38, 6)) AS c_dec, \
             CAST('2026-07-15 08:30:45.123456' AS TIMESTAMP) AS c_ts, \
             X'00DEADBEEF42' AS c_bin, 'goose_utf8_🚀_{seed_idx}' AS c_utf8, \
             PARSE_JSON('{{\"seed\":{seed_idx},\"nested\":[\"a\",true,42]}}') AS c_var \
             UNION ALL SELECT NULL, NULL, NULL, NULL, NULL"
        );
        let q_stream = check_ro.query(&sql, &[]).expect("c_stream query");
        let schema = q_stream.schema().clone();
        let batches = q_stream.collect_batches().expect("c_stream batches");
        let orig_rows = batches_to_rows(&batches);
        let mut stream = export_arrow_stream(schema.clone(), batches);
        // SAFETY: `stream` was just exported by `export_arrow_stream`.
        let (rt_schema, rt_batches) =
            unsafe { import_arrow_stream(&mut stream) }.expect("import c stream");
        assert_eq!(schema.fields().len(), rt_schema.fields().len());
        compare_rows(
            &orig_rows,
            &batches_to_rows(&rt_batches),
            &ResultPolicy::ordered(),
        )
        .expect("Arrow C stream parity");
        hits.arrow_c_stream_roundtrips += 1;
    }
}
