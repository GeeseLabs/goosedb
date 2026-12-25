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

    std::fs::remove_dir_all(root).unwrap();
}
