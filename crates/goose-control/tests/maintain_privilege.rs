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

//! End-to-end security tests for separated `MAINTAIN` privilege:
//! - `TableAccess::Maintain` + `CatalogAccessRule::maintain_roles`
//! - `query:maintain` OAuth/static-token scope (SQL `OPTIMIZE` / `EXPIRE SNAPSHOTS` without
//!   `INSERT`/`DELETE`/`DDL`/`Upload`)
//! - `LocationGrant::Maintain` (`m:<path>`) allowing compaction/GC while blocking data writes
//! - Mandatory rowset equivalence verification when caller lacks full `WRITE` privilege.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use goose_control::CatalogAccessPolicy;
use goose_control::CatalogAccessRule;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::MemoryJobStore;
use goose_control::TableAccess;
use goose_control::jobs::Authenticator;
use goose_io::LocationPolicy;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;
use goose_ir::WriteOriginWire;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::SessionContext;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

fn make_principal(subject: &str, roles: &[&str], scopes: &[&str]) -> Principal {
    Principal {
        subject: subject.into(),
        tenant: "default".into(),
        roles: roles.iter().map(|s| (*s).to_owned()).collect(),
        scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
        quota: Default::default(),
    }
}

async fn submit_and_wait(
    control: &ControlPlane,
    sql: &str,
) -> exn::Result<goose_control::JobRecord, goose_control::ControlError> {
    submit_with_origin_and_wait(control, sql, WriteOriginWire::Adhoc).await
}

async fn submit_with_origin_and_wait(
    control: &ControlPlane,
    sql: &str,
    write_origin: WriteOriginWire,
) -> exn::Result<goose_control::JobRecord, goose_control::ControlError> {
    let mut req = JobRequest::sql(sql);
    req.write_origin = write_origin;
    let mut job = control.jobs.submit(control.clone(), req)?;
    while !job.state.terminal() {
        job = control
            .jobs
            .wait(&job.job_id, Duration::from_secs(10))
            .await
            .expect("job should exist");
    }
    Ok(job)
}

async fn http_post_json(
    addr: std::net::SocketAddr,
    path: &str,
    body: &str,
    token: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth_header = token.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8_lossy(&resp).into_owned();
    let status: u16 = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    (status, text)
}

fn seed_managed_iceberg_table(
    warehouse: &std::path::Path,
    catalog: &str,
    namespace: &str,
    table: &str,
    owner: &str,
    rows: &[(i32, &str)],
) {
    let mut ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    ctx.set_write_origin(WriteOriginWire::Managed(owner.to_owned()));
    let spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.{catalog}]\ntype = \"iceberg\"\nuri = '{}'\nread_only = false\n",
        warehouse.display()
    ))
    .unwrap();
    ctx.apply_workspace(&spec, goose_lakehouse::workspace::TrustPosture::TrustedHost)
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE SCHEMA IF NOT EXISTS {catalog}.{namespace}"
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE {catalog}.{namespace}.{table} (id INT, tag VARCHAR) USING ICEBERG WITH ('goose.managed_by' = '{owner}')"
    ))
    .unwrap();
    for (id, tag) in rows {
        ctx.execute_etl_sql(&format!(
            "INSERT INTO {catalog}.{namespace}.{table} VALUES ({id}, '{tag}')"
        ))
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintain_scope_and_roles_separate_compaction_from_data_writes() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let wh = dir.join("lake");
    std::fs::create_dir_all(&wh).unwrap();

    let mut tokens = StaticTokens::default();
    tokens
        .add(
            "compactor-tok",
            make_principal("compactor", &["compactor"], &["query:maintain"]),
        )
        .unwrap();
    tokens
        .add(
            "hybrid-tok",
            make_principal(
                "hybrid",
                &["compactor"],
                &["query:read", "query:maintain", "query:write"],
            ),
        )
        .unwrap();
    tokens
        .add(
            "reader-tok",
            make_principal("reader", &["analyst"], &["query:read", "query:maintain"]),
        )
        .unwrap();
    tokens
        .add(
            "writer-tok",
            make_principal("writer", &["engineer"], &["query:read", "query:write"]),
        )
        .unwrap();

    let mut rules = BTreeMap::new();
    rules.insert(
        "lake".to_owned(),
        CatalogAccessRule {
            public: false,
            allow_roles: vec!["analyst".into()],
            maintain_roles: vec!["compactor".into()],
            write_roles: vec!["engineer".into()],
        },
    );
    let policy = CatalogAccessPolicy::deny_by_default(rules);

    // Verify unit-level CatalogAccessRule::permits matrix.
    let compactor_p = make_principal("compactor", &["compactor"], &["query:maintain"]);
    let analyst_p = make_principal("analyst", &["analyst"], &["query:read"]);
    let writer_p = make_principal("writer", &["engineer"], &["query:write"]);
    assert!(policy.allows("lake", &compactor_p, TableAccess::Maintain));
    assert!(!policy.allows("lake", &compactor_p, TableAccess::Write));
    assert!(!policy.allows("lake", &analyst_p, TableAccess::Maintain));
    assert!(policy.allows("lake", &writer_p, TableAccess::Maintain));
    assert!(policy.allows("lake", &writer_p, TableAccess::Write));

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(100)),
        JobOptions {
            authenticator: Some(Authenticator::Static(tokens)),
            ..JobOptions::default()
        },
    )
    .unwrap();

    // Seed an Iceberg table with 2 separate commits inside the directory mount as operator.
    let seed = ControlPlane::new(ControlPlaneConfig {
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    });
    seed.execute_sql(
        &format!(
            "CREATE TABLE events (id INT, tag VARCHAR) USING ICEBERG LOCATION '{}'",
            wh.join("events").display()
        ),
        None,
    )
    .unwrap();
    seed.execute_sql("INSERT INTO events VALUES (1, 'a')", None)
        .unwrap();
    seed.execute_sql("INSERT INTO events VALUES (2, 'b')", None)
        .unwrap();

    let spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.lake]\ntype = \"directory\"\nuri = '{}'\nread_only = false\n",
        wh.display()
    ))
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(policy));

    // Helper: derive principal-scoped ControlPlane for direct JobManager::submit checks.
    let scoped_plane = |principal: Principal| {
        let mut p = control.request_snapshot_for_test();
        *p.principal_mut_for_test() = Arc::new(principal);
        p
    };

    // 1. `compactor` (query:maintain + maintain_roles): OPTIMIZE and EXPIRE SNAPSHOTS succeed,
    //    while INSERT, DELETE, CREATE, DROP, and SELECT are denied.
    let compactor = scoped_plane(make_principal(
        "compactor",
        &["compactor"],
        &["query:maintain"],
    ));
    let opt = submit_and_wait(&compactor, "OPTIMIZE TABLE lake.events")
        .await
        .unwrap();
    assert_eq!(opt.state, JobState::Succeeded, "{:?}", opt.error);
    let gc = submit_and_wait(
        &compactor,
        "OPTIMIZE TABLE lake.events WITH (DATA = FALSE, EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')",
    )
    .await
    .unwrap();
    assert_eq!(gc.state, JobState::Succeeded, "{:?}", gc.error);

    for denied_sql in [
        "INSERT INTO lake.events VALUES (3, 'c')",
        "DELETE FROM lake.events WHERE id = 1",
        "CREATE TABLE lake.pwn (id INT)",
        "DROP TABLE lake.events PURGE",
        "SELECT * FROM lake.events",
    ] {
        let err = submit_and_wait(&compactor, denied_sql).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{denied_sql}: {err}");
    }

    // 2. `hybrid` has global `query:write` scope, but ONLY `maintain_roles` on `lake`: OPTIMIZE
    //    succeeds, while INSERT/DELETE/DROP are still rejected by CatalogAccessPolicy!
    let hybrid = scoped_plane(make_principal(
        "hybrid",
        &["compactor"],
        &["query:read", "query:maintain", "query:write"],
    ));
    let opt = submit_and_wait(&hybrid, "OPTIMIZE TABLE lake.events")
        .await
        .unwrap();
    assert_eq!(opt.state, JobState::Succeeded, "{:?}", opt.error);
    for denied_sql in [
        "INSERT INTO lake.events VALUES (4, 'd')",
        "DELETE FROM lake.events WHERE id = 1",
        "DROP TABLE lake.events PURGE",
    ] {
        let err = submit_and_wait(&hybrid, denied_sql).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{denied_sql}: {err}");
    }

    // 3. `reader` has `query:maintain` scope, but ONLY `allow_roles` (no `maintain_roles`):
    //    OPTIMIZE is denied.
    let reader = scoped_plane(make_principal(
        "reader",
        &["analyst"],
        &["query:read", "query:maintain"],
    ));
    let err = submit_and_wait(&reader, "OPTIMIZE TABLE lake.events")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    // 4. `writer` (backwards-compat: `write_roles` + `query:write`, no `query:maintain`): OPTIMIZE
    //    still succeeds.
    let writer = scoped_plane(make_principal(
        "writer",
        &["engineer"],
        &["query:read", "query:write"],
    ));
    let opt = submit_and_wait(&writer, "OPTIMIZE TABLE lake.events")
        .await
        .unwrap();
    assert_eq!(opt.state, JobState::Succeeded, "{:?}", opt.error);

    // 5. HTTP route gate + post-maintenance data integrity: `query:maintain` runs OPTIMIZE on
    //    /api/v1/query, is 403 on INSERT and /api/v1/uploads, and `reader` sees all 2 rows intact.
    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(server.serve(guard.watch()));

    let http_post = |path: &str, body: &str, token: &str| {
        let path = path.to_owned();
        let body = body.to_owned();
        let token = token.to_owned();
        async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let req = format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            stream.read_to_end(&mut resp).await.unwrap();
            let text = String::from_utf8_lossy(&resp).into_owned();
            let status: u16 = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|code| code.parse().ok())
                .unwrap_or(0);
            (status, text)
        }
    };

    let (status, resp) = http_post(
        "/api/v1/query",
        r#"{"sql":"OPTIMIZE TABLE lake.events"}"#,
        "compactor-tok",
    )
    .await;
    assert_eq!(
        status, 200,
        "HTTP OPTIMIZE with query:maintain failed: {resp}"
    );

    let (status, resp) = http_post(
        "/api/v1/query",
        r#"{"sql":"SELECT COUNT(*) AS n FROM lake.events"}"#,
        "reader-tok",
    )
    .await;
    assert_eq!(status, 200, "HTTP SELECT as reader failed: {resp}");
    let body = resp.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(parsed["rows"], serde_json::json!([[2]]), "{resp}");

    let (status, resp) = http_post(
        "/api/v1/query",
        r#"{"sql":"INSERT INTO lake.events VALUES (99, 'nope')"}"#,
        "compactor-tok",
    )
    .await;
    assert_eq!(
        status, 403,
        "HTTP INSERT with query:maintain must be 403: {resp}"
    );

    let (status, resp) = http_post("/api/v1/uploads", "a,b\n1,2\n", "compactor-tok").await;
    assert_eq!(
        status, 403,
        "HTTP upload with query:maintain must be 403: {resp}"
    );

    shutdown.request_shutdown();
    let _ = task.await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn maintain_location_grant_allows_optimize_and_blocks_data_writes() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let table_dir = dir.join("events");

    // Seed an Iceberg table with 2 separate files using full rw: permissions.
    let mut seed_ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    seed_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE events (id INT, note VARCHAR) USING ICEBERG LOCATION '{}'",
            table_dir.display()
        ))
        .unwrap();
    seed_ctx
        .execute_etl_sql("INSERT INTO events VALUES (1, 'one')")
        .unwrap();
    seed_ctx
        .execute_etl_sql("INSERT INTO events VALUES (2, 'two')")
        .unwrap();

    // Now create a maintainer SessionContext with ONLY `m:<dir>` grant (no `rw:`!).
    let maintain_policy = LocationPolicy::confined(Vec::new()).with_grants(vec![
        LocationGrant::parse(&format!("m:{}", dir.display())).unwrap(),
    ]);
    let mut maint_ctx = SessionContext::new().with_location_policy(maintain_policy);

    // OPTIMIZE against location succeeds (and runs with forced verify_rowset_equivalence = true).
    maint_ctx
        .execute_etl_sql(&format!("OPTIMIZE TABLE '{}'", table_dir.display()))
        .unwrap();
    maint_ctx
        .execute_etl_sql(&format!(
            "OPTIMIZE TABLE '{}' WITH (DATA = FALSE, EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')",
            table_dir.display()
        ))
        .unwrap();

    // Arbitrary writes (COPY TO / CREATE TABLE) are strictly blocked under `m:` grant.
    let copy_err = maint_ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 1 AS id) TO '{}'",
            dir.join("evil.parquet").display()
        ))
        .unwrap_err();
    assert_eq!(copy_err.code, ErrorCode::AccessDenied, "{copy_err}");

    let ddl_err = maint_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE pwn (id INT) USING ICEBERG LOCATION '{}'",
            dir.join("pwn_tbl").display()
        ))
        .unwrap_err();
    assert_eq!(ddl_err.code, ErrorCode::AccessDenied, "{ddl_err}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_plane_clamps_rw_grants_to_maintain_for_maintain_only_scope() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let table_dir = dir.join("events");

    let mut seed_ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    seed_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE events (id INT) USING ICEBERG LOCATION '{}'",
            table_dir.display()
        ))
        .unwrap();
    seed_ctx
        .execute_etl_sql("INSERT INTO events VALUES (1)")
        .unwrap();
    seed_ctx
        .execute_etl_sql("INSERT INTO events VALUES (2)")
        .unwrap();

    // Server grants `rw:<dir>`, while caller only holds `query:maintain` (no `query:write`).
    let server = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        location_grants: vec![LocationGrant::parse(&format!("rw:{}", dir.display())).unwrap()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();

    let mut maint = server.request_snapshot_for_test();
    *maint.principal_mut_for_test() = Arc::new(make_principal("maint", &[], &["query:maintain"]));

    let opt = submit_and_wait(&maint, &format!("OPTIMIZE TABLE '{}'", table_dir.display()))
        .await
        .unwrap();
    assert_eq!(opt.state, JobState::Succeeded, "{:?}", opt.error);

    let err = submit_and_wait(
        &maint,
        &format!(
            "COPY (SELECT 1 AS id) TO '{}'",
            dir.join("pwn.parquet").display()
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintain_rejected_on_read_only_mount_and_read_only_server() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let wh = dir.join("ro_lake");
    std::fs::create_dir_all(&wh).unwrap();

    // Seed table before mounting read-only.
    let seed = ControlPlane::new(ControlPlaneConfig {
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    });
    seed.execute_sql(
        &format!(
            "CREATE TABLE t (id INT) USING ICEBERG LOCATION '{}'",
            wh.join("t").display()
        ),
        None,
    )
    .unwrap();
    seed.execute_sql("INSERT INTO t VALUES (1)", None).unwrap();

    let rw_spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = '{}'\nread_only = false\n",
        wh.display()
    ))
    .unwrap();

    // 1. Read-only mount rejects OPTIMIZE even for a principal with maintain_roles.
    let mut rules = BTreeMap::new();
    rules.insert(
        "ro_lake".to_owned(),
        CatalogAccessRule {
            public: false,
            allow_roles: vec![],
            maintain_roles: vec!["compactor".into()],
            write_roles: vec!["compactor".into()],
        },
    );
    let ro_mount_plane = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(20)), JobOptions::default())
    .unwrap();
    let ro_spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = '{}'\nread_only = true\n",
        wh.display()
    ))
    .unwrap();
    ro_mount_plane
        .reload_workspace(None, Some(&ro_spec))
        .unwrap();
    ro_mount_plane.set_access_policy(Some(CatalogAccessPolicy::deny_by_default(rules)));
    let err = submit_and_wait(&ro_mount_plane, "OPTIMIZE TABLE ro_lake.t")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    // 2. Read-only server rejects OPTIMIZE WITH (both SQL job and direct optimize_table) even when
    //    mount is writable.
    let ro_server = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(20)),
        JobOptions {
            read_only: true,
            ..JobOptions::default()
        },
    )
    .unwrap();
    ro_server.reload_workspace(None, Some(&rw_spec)).unwrap();
    let err = submit_and_wait(&ro_server, "OPTIMIZE TABLE ro_lake.t")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
    let err = ro_server
        .optimize_table("ro_lake.t", &Default::default())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    // 3. Workspace with `[defaults] read_only = true` rejects OPTIMIZE even on a writable mount and
    //    writable server (both SQL job and direct execute_sql/optimize_table).
    let ro_ws_server = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        allowed_local_roots: vec![dir.clone()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(20)), JobOptions::default())
    .unwrap();
    let ro_defaults_spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[defaults]\nread_only = true\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = '{}'\nread_only = false\n",
        wh.display()
    ))
    .unwrap();
    ro_ws_server
        .reload_workspace(None, Some(&ro_defaults_spec))
        .unwrap();
    let err = submit_and_wait(&ro_ws_server, "OPTIMIZE TABLE ro_lake.t")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
    let err = ro_ws_server
        .optimize_table("ro_lake.t", &Default::default())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    // 4. Local-CAS / S3-CAS catalog under `m:<warehouse>` + `rw:<warehouse>/ns/tbl`: table path has
    //    `rw:` while `_catalog` only has `m:`, so direct writes fail while OPTIMIZE succeeds
    //    (forcing `verify_rowset_equivalence = true` via `_catalog` write check).
    let cas_wh = dir.join("cas_wh");
    std::fs::create_dir_all(&cas_wh).unwrap();
    let mut seed_cas = SessionContext::new().with_location_policy(LocationPolicy::default());
    let cas_spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.cas]\ntype = \"iceberg\"\nuri = '{}'\nread_only = false\n",
        cas_wh.display()
    ))
    .unwrap();
    seed_cas
        .apply_workspace(
            &cas_spec,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    seed_cas
        .execute_etl_sql("CREATE SCHEMA IF NOT EXISTS cas.ns")
        .unwrap();
    seed_cas
        .execute_etl_sql("CREATE TABLE cas.ns.items (id INT) USING ICEBERG")
        .unwrap();
    seed_cas
        .execute_etl_sql("INSERT INTO cas.ns.items VALUES (1)")
        .unwrap();
    seed_cas
        .execute_etl_sql("INSERT INTO cas.ns.items VALUES (2)")
        .unwrap();

    let ns_subpath = cas_wh.join("ns");
    let table_subpath = ns_subpath.join("items");
    let split_policy = LocationPolicy::confined(Vec::new()).with_grants(vec![
        LocationGrant::parse(&format!("m:{}", cas_wh.display())).unwrap(),
        LocationGrant::parse(&format!("rw:{}", ns_subpath.display())).unwrap(),
    ]);
    assert!(
        split_policy
            .check_write_path(&table_subpath.to_string_lossy())
            .is_ok()
    );
    assert!(
        split_policy
            .check_write_path(&goose_io::child_uri(&cas_wh.to_string_lossy(), "_catalog"))
            .is_err()
    );
    let mut maint_cas = SessionContext::new().with_location_policy(split_policy);
    maint_cas
        .apply_workspace(
            &cas_spec,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    maint_cas
        .execute_etl_sql("OPTIMIZE TABLE cas.ns.items")
        .unwrap();
    let insert_err = maint_cas
        .execute_etl_sql("INSERT INTO cas.ns.items VALUES (3)")
        .unwrap_err();
    assert!(
        insert_err.code == ErrorCode::AccessDenied
            || insert_err.message.contains("outside the configured roots"),
        "expected access denial on _catalog write, got: {insert_err}"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintain_scope_with_managed_writer_role_compacts_owned_table_and_blocks_dml_and_foreign_owners()
 {
    let dir = tempfile::tempdir().unwrap();
    let curated_wh = dir.path().join("curated");
    let foreign_wh = dir.path().join("foreign");
    std::fs::create_dir_all(&curated_wh).unwrap();
    std::fs::create_dir_all(&foreign_wh).unwrap();

    seed_managed_iceberg_table(
        &curated_wh,
        "curated",
        "default",
        "clean_orders",
        "gooseflow",
        &[(1, "a"), (2, "b")],
    );
    seed_managed_iceberg_table(
        &foreign_wh,
        "foreign",
        "public",
        "raw_orders",
        "postberg",
        &[(10, "p1"), (20, "p2")],
    );

    let mut tokens = StaticTokens::default();
    tokens
        .add(
            "gf-maint-tok",
            make_principal(
                "gf-maint",
                &["managed-writer:gooseflow"],
                &["query:maintain"],
            ),
        )
        .unwrap();
    tokens
        .add(
            "gf-maint-read-tok",
            make_principal(
                "gf-maint-read",
                &["managed-writer:gooseflow"],
                &["query:read", "query:maintain"],
            ),
        )
        .unwrap();
    tokens
        .add(
            "maint-no-role-tok",
            make_principal("maint-no-role", &[], &["query:maintain"]),
        )
        .unwrap();
    tokens
        .add(
            "client-tok",
            make_principal("lakehouse-client", &[], &["query:read", "query:write"]),
        )
        .unwrap();
    tokens
        .add("reader-tok", make_principal("reader", &[], &["query:read"]))
        .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        allowed_local_roots: vec![dir.path().to_path_buf()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(100)),
        JobOptions {
            authenticator: Some(Authenticator::Static(tokens)),
            ..JobOptions::default()
        },
    )
    .unwrap();

    let spec = WorkspaceSpec::parse(&format!(
        "version = 1\n\
         [catalogs.curated]\n\
         type = \"iceberg\"\n\
         uri = '{}'\n\
         read_only = false\n\
         [catalogs.foreign]\n\
         type = \"iceberg\"\n\
         uri = '{}'\n\
         read_only = false\n",
        curated_wh.display(),
        foreign_wh.display(),
    ))
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();

    let iceberg_stats = |ctrl: &ControlPlane, fq: &str| -> (i64, Vec<String>) {
        let overlay = ctrl.session_overlay();
        let files = overlay
            .execute_sql(
                &format!("SELECT COUNT(*) FROM iceberg_files('{fq}') WHERE content = 0"),
                Some(1),
            )
            .unwrap();
        let file_count = files.rows[0][0].as_i64().unwrap();
        let snaps = overlay
            .execute_sql(
                &format!(
                    "SELECT snapshot_id FROM iceberg_snapshots('{fq}') ORDER BY committed_at DESC"
                ),
                Some(64),
            )
            .unwrap();
        let snap_ids = snaps
            .rows
            .iter()
            .map(|r| match &r[0] {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        (file_count, snap_ids)
    };

    let (before_files, before_snaps) = iceberg_stats(&control, "curated.default.clean_orders");
    assert_eq!(before_files, 2);

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(server.serve(guard.watch()));

    // 1. `query:maintain` + `managed-writer:gooseflow` compacts the `gooseflow`-managed table on
    //    `/api/v1/query` (with rowset equivalence verification forced because caller lacks
    //    `query:write`).
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"OPTIMIZE TABLE curated.default.clean_orders","write_origin":{"managed":"gooseflow"}}"#,
        Some("gf-maint-tok"),
    )
    .await;
    assert_eq!(status, 200, "managed OPTIMIZE failed: {resp}");

    let (after_files, after_snaps) = iceberg_stats(&control, "curated.default.clean_orders");
    assert_eq!(after_files, 1, "expected 2 small files compacted to 1");
    assert_ne!(after_snaps.first(), before_snaps.first());

    // Also verify snapshot expiration works under `query:maintain` + `managed-writer:gooseflow`.
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"OPTIMIZE TABLE curated.default.clean_orders WITH (DATA = FALSE, EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')","write_origin":{"managed":"gooseflow"}}"#,
        Some("gf-maint-tok"),
    )
    .await;
    assert_eq!(status, 200, "managed EXPIRE SNAPSHOTS failed: {resp}");

    // 2. Logical DML, DDL, and mixed OPTIMIZE+DML scripts remain 403 for `query:maintain`-only.
    for denied_sql in [
        "INSERT INTO curated.default.clean_orders VALUES (3, 'c')",
        "DELETE FROM curated.default.clean_orders WHERE id = 1",
        "CREATE TABLE curated.default.pwn (id INT)",
        "CREATE VIEW curated.default.v AS SELECT 1",
        "DROP TABLE curated.default.clean_orders",
        "OPTIMIZE TABLE curated.default.clean_orders; INSERT INTO curated.default.clean_orders VALUES (4, 'd')",
    ] {
        let body = serde_json::json!({
            "sql": denied_sql,
            "write_origin": {"managed": "gooseflow"},
        })
        .to_string();
        for path in ["/api/v1/query", "/api/v1/jobs"] {
            let (status, resp) = http_post_json(addr, path, &body, Some("gf-maint-tok")).await;
            assert_eq!(
                status, 403,
                "expected 403 on {path} for {denied_sql}, got {resp}"
            );
        }
    }

    // 3. Statement-kind defense-in-depth: a principal with `query:read` + `query:maintain` +
    //    `managed-writer:gooseflow` (no `query:write`) is rejected with 403 when sending
    //    `Managed("gooseflow")` on non-maintenance SQL (SELECT or CREATE VIEW), while OPTIMIZE
    //    succeeds.
    for denied_sql in ["SELECT 1", "CREATE VIEW curated.default.v AS SELECT 1"] {
        let body = serde_json::json!({
            "sql": denied_sql,
            "write_origin": {"managed": "gooseflow"},
        })
        .to_string();
        let (status, resp) =
            http_post_json(addr, "/api/v1/jobs", &body, Some("gf-maint-read-tok")).await;
        assert_eq!(
            status, 403,
            "non-maintenance Managed request without query:write must be 403 for {denied_sql}: {resp}"
        );
    }
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"OPTIMIZE TABLE curated.default.clean_orders","write_origin":{"managed":"gooseflow"}}"#,
        Some("gf-maint-read-tok"),
    )
    .await;
    assert_eq!(status, 200, "{resp}");

    // 4. Foreign-owner protection: `gooseflow` maintainer cannot compact a `postberg`-managed table
    //    (even on a writable catalog) with `Managed("gooseflow")`, `Managed("postberg")`, or
    //    `"override"`, and a maintainer without `managed-writer:gooseflow` is rejected on
    //    `clean_orders`.
    for (token, origin, target_table) in [
        (
            "gf-maint-tok",
            serde_json::json!({"managed": "gooseflow"}),
            "foreign.public.raw_orders",
        ),
        (
            "gf-maint-tok",
            serde_json::json!({"managed": "postberg"}),
            "foreign.public.raw_orders",
        ),
        (
            "gf-maint-tok",
            serde_json::json!("override"),
            "curated.default.clean_orders",
        ),
        (
            "maint-no-role-tok",
            serde_json::json!({"managed": "gooseflow"}),
            "curated.default.clean_orders",
        ),
        (
            "maint-no-role-tok",
            serde_json::json!("adhoc"),
            "curated.default.clean_orders",
        ),
    ] {
        let body = serde_json::json!({
            "sql": format!("OPTIMIZE TABLE {target_table}"),
            "write_origin": origin,
        })
        .to_string();
        let (status, resp) = http_post_json(addr, "/api/v1/query", &body, Some(token)).await;
        assert_eq!(
            status, 403,
            "expected 403 for token={token} origin={origin} table={target_table}: {resp}"
        );
    }

    // 5. Least-privilege ad-hoc client (`query:read` + `query:write`, no `managed-writer:*`, no
    //    `cluster:admin`) gets 403 on `clean_orders` even when spoofing `write_origin`.
    for path in ["/api/v1/query", "/api/v1/jobs"] {
        for spoofed in [
            serde_json::json!({"managed": "gooseflow"}),
            serde_json::json!("override"),
        ] {
            let body = serde_json::json!({
                "sql": "INSERT INTO curated.default.clean_orders VALUES (99, 'spoof')",
                "write_origin": spoofed,
            })
            .to_string();
            let (status, resp) = http_post_json(addr, path, &body, Some("client-tok")).await;
            assert_eq!(status, 403, "spoofed origin must be 403 on {path}: {resp}");
        }
    }

    // 6. Verify rows remain intact after compaction and denied attacks.
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"SELECT id, tag FROM curated.default.clean_orders ORDER BY id"}"#,
        Some("reader-tok"),
    )
    .await;
    assert_eq!(status, 200, "{resp}");
    let body = resp.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(parsed["rows"], serde_json::json!([[1, "a"], [2, "b"]]));

    let (foreign_files, _) = iceberg_stats(&control, "foreign.public.raw_orders");
    assert_eq!(foreign_files, 2);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_compact_if_idle_compacts_writable_managed_table_and_skips_read_only_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let raw_wh = dir.path().join("raw");
    let curated_wh = dir.path().join("curated");
    std::fs::create_dir_all(&raw_wh).unwrap();
    std::fs::create_dir_all(&curated_wh).unwrap();

    seed_managed_iceberg_table(
        &raw_wh,
        "raw",
        "public",
        "orders",
        "postberg",
        &[(100, "r1"), (101, "r2")],
    );
    seed_managed_iceberg_table(
        &curated_wh,
        "curated",
        "default",
        "clean_orders",
        "gooseflow",
        &[(1, "a"), (2, "b")],
    );

    let spec = WorkspaceSpec::parse(&format!(
        "version = 1\n\
         [catalogs.raw]\n\
         type = \"iceberg\"\n\
         uri = '{}'\n\
         read_only = true\n\
         [catalogs.curated]\n\
         type = \"iceberg\"\n\
         uri = '{}'\n\
         read_only = false\n",
        raw_wh.display(),
        curated_wh.display(),
    ))
    .unwrap();

    // 1. Read-only server never auto-compacts even writable catalogs.
    let ro_control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        allowed_local_roots: vec![dir.path().to_path_buf()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(16)),
        JobOptions {
            read_only: true,
            ..JobOptions::default()
        },
    )
    .unwrap();
    let iceberg_stats = |ctrl: &ControlPlane, fq: &str| -> (i64, Vec<String>) {
        let overlay = ctrl.session_overlay();
        let files = overlay
            .execute_sql(
                &format!("SELECT COUNT(*) FROM iceberg_files('{fq}') WHERE content = 0"),
                Some(1),
            )
            .unwrap();
        let file_count = files.rows[0][0].as_i64().unwrap();
        let snaps = overlay
            .execute_sql(
                &format!(
                    "SELECT snapshot_id FROM iceberg_snapshots('{fq}') ORDER BY committed_at DESC"
                ),
                Some(64),
            )
            .unwrap();
        let snap_ids = snaps
            .rows
            .iter()
            .map(|r| match &r[0] {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        (file_count, snap_ids)
    };

    ro_control.reload_workspace(None, Some(&spec)).unwrap();
    ro_control.auto_compact_if_idle().await.unwrap();
    assert_eq!(
        iceberg_stats(&ro_control, "curated.default.clean_orders").0,
        2
    );

    // 2. Writable coordinator auto-compacts `curated.default.clean_orders` (`goose.managed_by =
    //    gooseflow`) with rowset equivalence and without expiring snapshots, while skipping
    //    `read_only = true` `raw.public.orders` (`goose.managed_by = postberg`).
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        allowed_local_roots: vec![dir.path().to_path_buf()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();

    let (raw_before_files, raw_before_snaps) = iceberg_stats(&control, "raw.public.orders");
    let (curated_before_files, curated_before_snaps) =
        iceberg_stats(&control, "curated.default.clean_orders");
    assert_eq!(raw_before_files, 2);
    assert_eq!(curated_before_files, 2);

    control.auto_compact_if_idle().await.unwrap();

    let (raw_after_files, raw_after_snaps) = iceberg_stats(&control, "raw.public.orders");
    let (curated_after_files, curated_after_snaps) =
        iceberg_stats(&control, "curated.default.clean_orders");

    // `raw` (read_only = true, postberg-owned) must remain untouched.
    assert_eq!(raw_after_snaps, raw_before_snaps);
    assert_eq!(raw_after_files, 2);

    // `curated` (writable, gooseflow-owned) must be physically compacted while keeping all prior
    // snapshots intact (`expire_snapshots = false`, `remove_orphans = false`).
    assert_ne!(curated_after_snaps.first(), curated_before_snaps.first());
    assert_eq!(curated_after_files, 1);
    assert_eq!(curated_after_snaps.len(), curated_before_snaps.len() + 1);

    // Confirm exact rows and preserved `goose.managed_by = gooseflow` fence after auto-compaction.
    let rows = control
        .session_overlay()
        .execute_sql(
            "SELECT id, tag FROM curated.default.clean_orders ORDER BY id",
            Some(10),
        )
        .unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![serde_json::json!(1), serde_json::json!("a")],
            vec![serde_json::json!(2), serde_json::json!("b")],
        ]
    );
    let adhoc_err = submit_with_origin_and_wait(
        &control,
        "INSERT INTO curated.default.clean_orders VALUES (3, 'c')",
        WriteOriginWire::Adhoc,
    )
    .await
    .unwrap();
    assert_eq!(adhoc_err.state, JobState::Failed);
    assert_eq!(adhoc_err.error_code.as_deref(), Some("access_denied"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_local_server_allows_managed_owner_while_blocking_adhoc_and_override() {
    let dir = tempfile::tempdir().unwrap();
    let curated_wh = dir.path().join("curated");
    std::fs::create_dir_all(&curated_wh).unwrap();

    seed_managed_iceberg_table(
        &curated_wh,
        "curated",
        "default",
        "clean_orders",
        "gooseflow",
        &[(1, "a")],
    );
    seed_managed_iceberg_table(
        &curated_wh,
        "curated",
        "default",
        "raw_orders",
        "postberg",
        &[(10, "p1")],
    );

    // Zero tokens / JWT configured (`requires_auth() == false`): explicit local dev server.
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        allowed_local_roots: vec![dir.path().to_path_buf()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(64)), JobOptions::default())
    .unwrap();
    assert!(!control.auth_state_for_test().requires_auth());

    let spec = WorkspaceSpec::parse(&format!(
        "version = 1\n[catalogs.curated]\ntype = \"iceberg\"\nuri = '{}'\nread_only = false\n",
        curated_wh.display(),
    ))
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(server.serve(guard.watch()));

    // 1. Matching `Managed("gooseflow")` write and OPTIMIZE succeed without auth ceremony on both
    //    `/api/v1/query` and `/api/v1/jobs`.
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"INSERT INTO curated.default.clean_orders VALUES (2, 'b')","write_origin":{"managed":"gooseflow"}}"#,
        None,
    )
    .await;
    assert_eq!(status, 200, "local Managed INSERT on /query failed: {resp}");

    let (status, resp) = http_post_json(
        addr,
        "/api/v1/jobs",
        r#"{"sql":"INSERT INTO curated.default.clean_orders VALUES (3, 'c')","write_origin":{"managed":"gooseflow"},"wait_ms":10000}"#,
        None,
    )
    .await;
    assert_eq!(status, 200, "local Managed INSERT on /jobs failed: {resp}");
    let job_body = resp.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let job_json: serde_json::Value = serde_json::from_str(job_body).unwrap();
    assert_eq!(job_json["state"], "SUCCEEDED", "{resp}");

    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"OPTIMIZE TABLE curated.default.clean_orders","write_origin":{"managed":"gooseflow"}}"#,
        None,
    )
    .await;
    assert_eq!(status, 200, "local Managed OPTIMIZE failed: {resp}");

    // 2. Ad-hoc writes (omitted or explicit `"adhoc"`) still get 403 on `gooseflow`-owned tables.
    for body in [
        r#"{"sql":"INSERT INTO curated.default.clean_orders VALUES (99, 'adhoc')"}"#,
        r#"{"sql":"INSERT INTO curated.default.clean_orders VALUES (99, 'adhoc')","write_origin":"adhoc"}"#,
        r#"{"sql":"DROP TABLE curated.default.clean_orders"}"#,
    ] {
        let (status, resp) = http_post_json(addr, "/api/v1/query", body, None).await;
        assert_eq!(
            status, 403,
            "Adhoc mutation on gooseflow table must be 403: {resp}"
        );
    }

    // 3. Mismatched owner (`Managed("gooseflow")` against `postberg`-owned table) stays 403.
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"INSERT INTO curated.default.raw_orders VALUES (20, 'wrong')","write_origin":{"managed":"gooseflow"}}"#,
        None,
    )
    .await;
    assert_eq!(
        status, 403,
        "mismatched Managed owner on local server must be 403: {resp}"
    );

    // 4. `"override"` still requires authenticated `cluster:admin` (403 on unauthenticated server).
    for path in ["/api/v1/query", "/api/v1/jobs"] {
        let (status, resp) = http_post_json(
            addr,
            path,
            r#"{"sql":"INSERT INTO curated.default.clean_orders VALUES (88, 'override')","write_origin":"override"}"#,
            None,
        )
        .await;
        assert_eq!(
            status, 403,
            "unauthenticated override must be 403 on {path}: {resp}"
        );
    }

    // 5. Invalid owner name still returns 400.
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"SELECT 1","write_origin":{"managed":"   "}}"#,
        None,
    )
    .await;
    assert_eq!(status, 400, "blank managed owner must be 400: {resp}");

    // Confirm exact rows landed (only rows 1, 2, 3).
    let (status, resp) = http_post_json(
        addr,
        "/api/v1/query",
        r#"{"sql":"SELECT id, tag FROM curated.default.clean_orders ORDER BY id"}"#,
        None,
    )
    .await;
    assert_eq!(status, 200, "{resp}");
    let body = resp.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(
        parsed["rows"],
        serde_json::json!([[1, "a"], [2, "b"], [3, "c"]])
    );

    shutdown.request_shutdown();
    let _ = task.await;
}
