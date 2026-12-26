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

    // P1-1: Externally committed new Iceberg branch triggers refresh before time-travel binding.
    let meta_dir = src_loc.join("metadata");
    let v2_path = meta_dir.join("v2.metadata.json");
    let mut meta_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&v2_path).unwrap()).unwrap();
    let snap_id = meta_json["current-snapshot-id"].as_i64().unwrap();
    meta_json["refs"] = serde_json::json!({
        "main": { "snapshot-id": snap_id, "type": "branch" },
        "release": { "snapshot-id": snap_id, "type": "branch" }
    });
    std::fs::write(
        meta_dir.join("v3.metadata.json"),
        serde_json::to_string(&meta_json).unwrap(),
    )
    .unwrap();

    let branch_rows = control
        .execute_sql(
            "SELECT id FROM secret_src AT (BRANCH => 'release')",
            Some(10),
        )
        .unwrap();
    assert_eq!(branch_rows.rows.len(), 1);

    // P0-2: TableAuthorizer denies CLONE via memory.default.<name> canonicalization.
    struct DenySecretSrc;
    impl goose_control::TableAuthorizer for DenySecretSrc {
        fn authorize(
            &self,
            _principal: &goose_io::auth::Principal,
            access: goose_control::TableAccess,
            resource: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), goose_control::ControlError> {
            if access == goose_control::TableAccess::Select && resource.table_name == "secret_src" {
                exn::bail!(goose_control::ControlError::access_denied(
                    "secret_src denied by policy"
                ));
            }
            Ok(())
        }
    }
    let denied_control = control
        .clone()
        .with_table_authorizer(Arc::new(DenySecretSrc));
    let policy_err = denied_control
        .execute_sql(
            &format!(
                "CREATE TABLE policy_exfil CLONE memory.default.secret_src LOCATION '{}'",
                dir.path().join("policy_exfil").display()
            ),
            None,
        )
        .unwrap_err();
    assert_eq!(policy_err.code, ErrorCode::AccessDenied, "{policy_err}");

    // B6: iceberg_diff resolves registered table names through TableAuthorizer just like
    // iceberg_snapshot and iceberg_metadata.
    control
        .execute_sql("INSERT INTO secret_src VALUES (2, 'second')", None)
        .unwrap();
    let v4_path = meta_dir.join("v4.metadata.json");
    let v4_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&v4_path).unwrap()).unwrap();
    let snap2 = v4_json["current-snapshot-id"].as_i64().unwrap();
    let diff_sql = format!("SELECT * FROM iceberg_diff('secret_src', {snap_id}, {snap2})");
    let diff_rows = control.execute_sql(&diff_sql, Some(10)).unwrap();
    assert_eq!(diff_rows.rows.len(), 1);
    let diff_err = denied_control.execute_sql(&diff_sql, Some(10)).unwrap_err();
    assert_eq!(diff_err.code, ErrorCode::AccessDenied, "{diff_err}");
}
