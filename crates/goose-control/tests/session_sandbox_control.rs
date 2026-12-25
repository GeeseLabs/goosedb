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
use goose_ir::ErrorCode;

#[test]
fn control_plane_enforces_sandbox_deescalation_and_lock() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("data.csv");
    std::fs::write(
        &csv,
        "id,val\n1,aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n2,bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    )
    .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..ControlPlaneConfig::default()
    });

    // 1. SHOW sandbox works and returns 7 settings.
    let res = control.execute_sql("SHOW sandbox", None).unwrap();
    assert_eq!(res.total_rows, 7);

    // 2. De-escalate to read-only + deny-local + lock, then verify writes, local scans, and
    //    unlocking all fail closed with AccessDenied.
    control
        .execute_sql("SET sandbox_read_only = true", None)
        .unwrap();
    let write_err = control
        .execute_sql("CREATE TABLE blocked (x INT)", None)
        .unwrap_err();
    assert_eq!(write_err.code, ErrorCode::AccessDenied, "{write_err}");

    control
        .execute_sql("SET sandbox_deny_local = true", None)
        .unwrap();
    let local_err = control
        .execute_sql(&format!("SELECT * FROM '{}'", csv.display()), None)
        .unwrap_err();
    assert_eq!(local_err.code, ErrorCode::AccessDenied, "{local_err}");

    control
        .execute_sql("SET sandbox_lock = true", None)
        .unwrap();
    let unlock_err = control
        .execute_sql("SET sandbox_lock = false", None)
        .unwrap_err();
    assert_eq!(unlock_err.code, ErrorCode::AccessDenied, "{unlock_err}");

    std::fs::remove_dir_all(dir).unwrap();
}
