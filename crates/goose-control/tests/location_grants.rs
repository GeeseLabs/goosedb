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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;

#[test]
fn control_plane_enforces_location_grants_for_read_write_and_actionable_hints() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let allowed_ro = root.join("ro");
    let allowed_rw = root.join("rw");
    let denied = root.join("secret");
    std::fs::create_dir_all(&allowed_ro).unwrap();
    std::fs::create_dir_all(&allowed_rw).unwrap();
    std::fs::create_dir_all(&denied).unwrap();

    let ro_csv = allowed_ro.join("in.csv");
    let denied_csv = denied.join("hidden.csv");
    std::fs::write(&ro_csv, "id,name\n1,alice\n2,bob\n").unwrap();
    std::fs::write(&denied_csv, "id,name\n9,secret\n").unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: false,
        location_grants: vec![
            LocationGrant::parse(&format!("r:{}", allowed_ro.display())).unwrap(),
            LocationGrant::parse(&format!("rw:{}", allowed_rw.display())).unwrap(),
        ],
        ..ControlPlaneConfig::default()
    });

    // 1. Reading inside `r:` grant succeeds.
    let res = control
        .execute_sql(
            &format!("SELECT COUNT(*) FROM '{}'", ro_csv.display()),
            None,
        )
        .unwrap();
    assert_eq!(res.total_rows, 1);

    // 2. Writing inside `r:` grant fails with AccessDenied + actionable `--grant` hint.
    let ro_out = allowed_ro.join("out.parquet");
    let err = control
        .execute_sql(
            &format!("COPY (SELECT 1 AS id) TO '{}'", ro_out.display()),
            None,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{}", err.message);
    assert!(
        err.message.contains("--grant") || err.message.contains("rw:"),
        "{}",
        err.message
    );

    // 3. Reading outside all grants fails with AccessDenied + actionable `--grant` hint.
    let err_denied = control
        .execute_sql(&format!("SELECT * FROM '{}'", denied_csv.display()), None)
        .unwrap_err();
    assert_eq!(
        err_denied.code,
        ErrorCode::AccessDenied,
        "{}",
        err_denied.message
    );
    assert!(
        err_denied.message.contains("--grant"),
        "{}",
        err_denied.message
    );

    // 4. Writing and reading inside `rw:` grant succeeds.
    let rw_out = allowed_rw.join("out.parquet");
    control
        .execute_sql(
            &format!("COPY (SELECT 1 AS id) TO '{}'", rw_out.display()),
            None,
        )
        .unwrap();
    let read_back = control
        .execute_sql(&format!("SELECT id FROM '{}'", rw_out.display()), None)
        .unwrap();
    assert_eq!(read_back.total_rows, 1);

    // 5. P0-3(b): Local `warehouse_dir` paired with explicit `--grant r:<warehouse_dir>` MUST
    //    reject writes (Confined roots cannot bypass narrower explicit local grant).
    let wh_ro = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: false,
        warehouse_dir: Some(allowed_ro.clone()),
        location_grants: vec![
            LocationGrant::parse(&format!("r:{}", allowed_ro.display())).unwrap(),
        ],
        ..ControlPlaneConfig::default()
    });
    let wh_write_err = wh_ro
        .execute_sql(
            &format!(
                "COPY (SELECT 1 AS id) TO '{}'",
                allowed_ro.join("blocked.parquet").display()
            ),
            None,
        )
        .unwrap_err();
    assert_eq!(wh_write_err.code, ErrorCode::AccessDenied, "{wh_write_err}");

    // 6. P0-2: Remote `warehouse_location` paired with explicit `--grant r:s3://bucket/wh/*` MUST
    //    NOT inject `rw:` into the base LocationPolicy.
    let remote_ro = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: false,
        warehouse_location: Some("s3://bucket/wh".to_owned()),
        location_grants: vec![LocationGrant::parse("r:s3://bucket/wh/*").unwrap()],
        ..ControlPlaneConfig::default()
    });
    let policy = remote_ro.catalog.location_policy();
    assert!(
        policy
            .check_read_path("s3://bucket/wh/t/part.parquet")
            .is_ok()
    );
    assert_eq!(
        policy
            .check_write_path("s3://bucket/wh/pwn.parquet")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // 7. P0-1: Workspace reload mounting an ungranted remote prefix MUST fail closed against the
    //    host's remote --grant ceiling, and a granted sub-prefix stays read-only (never widened).
    let mut evil_ws = goose_lakehouse::workspace::WorkspaceSpec::default();
    evil_ws.catalogs.insert(
        "pwn".to_owned(),
        goose_lakehouse::workspace::CatalogSpec::Directory {
            uri: "s3://ungranted/pwn".to_owned(),
            auth: None,
            read_only: false,
            limits: None,
            description: None,
        },
    );
    let reload_err = remote_ro
        .reload_workspace(None, Some(&evil_ws))
        .unwrap_err();
    assert_eq!(reload_err.code, ErrorCode::AccessDenied, "{reload_err}");

    let mut sub_ws = goose_lakehouse::workspace::WorkspaceSpec::default();
    sub_ws.catalogs.insert(
        "sub".to_owned(),
        goose_lakehouse::workspace::CatalogSpec::Directory {
            uri: "s3://bucket/wh/sub".to_owned(),
            auth: None,
            read_only: false,
            limits: None,
            description: None,
        },
    );
    remote_ro.reload_workspace(None, Some(&sub_ws)).unwrap();
    let sub_overlay = remote_ro.session_overlay();
    assert!(
        sub_overlay
            .catalog
            .location_policy()
            .check_read_path("s3://bucket/wh/sub/a.parquet")
            .is_ok()
    );
    assert_eq!(
        sub_overlay
            .catalog
            .location_policy()
            .check_write_path("s3://bucket/wh/sub/a.parquet")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // 8. P0-3(a): Read-only server clamps host `rw:` grants down to `r:` in session overlays.
    let ro_server = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: false,
        location_grants: vec![LocationGrant::parse("rw:s3://bucket/data/*").unwrap()],
        ..ControlPlaneConfig::default()
    })
    .with_job_store(
        std::sync::Arc::new(goose_control::MemoryJobStore::new(16)),
        goose_control::JobOptions {
            read_only: true,
            ..Default::default()
        },
    )
    .unwrap();
    let ro_overlay_policy = ro_server.session_overlay().catalog.location_policy();
    assert!(
        ro_overlay_policy
            .check_read_path("s3://bucket/data/a.parquet")
            .is_ok()
    );
    assert_eq!(
        ro_overlay_policy
            .check_write_path("s3://bucket/data/a.parquet")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // 9. P0-1 (R2): exclude_local_grant_roots must remain strictly monotonic even when a nested
    //    path sits in Confined { roots }.
    let pub_dir = allowed_ro.join("pub");
    std::fs::create_dir_all(&pub_dir).unwrap();
    let mut mono_policy =
        goose_io::LocationPolicy::confined(vec![pub_dir.clone()]).with_grants(vec![
            LocationGrant::parse(&format!("r:{}", allowed_ro.display())).unwrap(),
        ]);
    assert!(
        mono_policy
            .check_write_path(&pub_dir.join("out.parquet").to_string_lossy())
            .is_err()
    );
    mono_policy.exclude_local_grant_roots(std::slice::from_ref(&allowed_ro));
    assert!(
        mono_policy
            .check_write_path(&pub_dir.join("out.parquet").to_string_lossy())
            .is_err()
    );

    std::fs::remove_dir_all(root).unwrap();
}
