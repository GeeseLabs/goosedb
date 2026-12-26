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
use goose_dataframe::SessionContext;
use goose_io::LocationPolicy;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::policy::LocationGrant;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::ErrorCode;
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
    let mut job = control.jobs.submit(control.clone(), JobRequest::sql(sql))?;
    while !job.state.terminal() {
        job = control
            .jobs
            .wait(&job.job_id, Duration::from_secs(10))
            .await
            .expect("job should exist");
    }
    Ok(job)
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
        "version = 1\n[catalogs.lake]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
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
        "OPTIMIZE TABLE lake.events (DATA = FALSE, EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')",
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
            "OPTIMIZE TABLE '{}' (DATA = FALSE, EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')",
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
        "version = 1\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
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
        "version = 1\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = \"{}\"\nread_only = true\n",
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

    // 2. Read-only server rejects OPTIMIZE (both SQL job and direct optimize_table) even when mount
    //    is writable.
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
        "version = 1\n[defaults]\nread_only = true\n[catalogs.ro_lake]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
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
        "version = 1\n[catalogs.cas]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
        cas_wh.display()
    ))
    .unwrap();
    seed_cas
        .apply_workspace(&cas_spec, goose_io::workspace::TrustPosture::TrustedHost)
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
        .apply_workspace(&cas_spec, goose_io::workspace::TrustPosture::TrustedHost)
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
