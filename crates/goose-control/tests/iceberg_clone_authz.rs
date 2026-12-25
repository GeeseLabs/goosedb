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

use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_ir::ErrorCode;

#[test]
fn clone_table_requires_query_read_and_write_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let src_loc = dir.path().join("secret_src");
    let exfil_loc = dir.path().join("exfil_dst");
    let ok_loc = dir.path().join("ok_dst");

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .execute_sql(
            &format!(
                "CREATE TABLE secret_src (id BIGINT, secret VARCHAR) \
                 USING ICEBERG LOCATION '{}'",
                src_loc.display()
            ),
            None,
        )
        .unwrap();
    control
        .execute_sql("INSERT INTO secret_src VALUES (1, 'classified')", None)
        .unwrap();

    // Write-only principal (without query:read) MUST be denied CLONE without creating dst.
    let mut write_only = control.clone();
    let mut principal = goose_io::auth::Principal::operator();
    principal.scopes = ["query:write".to_owned()].into();
    *write_only.principal_mut_for_test() = Arc::new(principal);

    let err = write_only
        .execute_sql(
            &format!(
                "CREATE TABLE exfil_dst CLONE secret_src LOCATION '{}'",
                exfil_loc.display()
            ),
            None,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
    assert!(err.message.contains("query:read"), "{err}");
    assert!(!exfil_loc.exists(), "denied CLONE must not write target");

    // CLONE is classified as a write statement (requires query:write on job/HTTP/pgwire).
    assert!(
        goose_sql::validate_read_only_sql(&format!(
            "CREATE TABLE ro_dst CLONE secret_src LOCATION '{}'",
            dir.path().join("ro_dst").display()
        ))
        .is_err()
    );

    // Authorized principal (query:read + query:write) succeeds and reads cloned data.
    control
        .execute_sql(
            &format!(
                "CREATE TABLE ok_dst CLONE secret_src LOCATION '{}'",
                ok_loc.display()
            ),
            None,
        )
        .unwrap();
    let rows = control
        .execute_sql("SELECT id, secret FROM ok_dst", Some(10))
        .unwrap();
    assert_eq!(rows.rows.len(), 1);
}
