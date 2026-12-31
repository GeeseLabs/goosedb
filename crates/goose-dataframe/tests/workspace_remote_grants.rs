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

use goose_io::LocationPolicy;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceFormat;
use goose_lakehouse::workspace::parse_str;
use goose_session::SessionContext;

#[test]
fn remote_untrusted_workspace_and_sync_enforce_host_remote_grants() {
    let strict_allowed = LocationPolicy::confined(Vec::new()).with_grants(vec![
        LocationGrant::parse("r:s3://allowed-bucket/ok/*").unwrap(),
    ]);

    // 1. RemoteUntrusted catalog mount outside host remote grants is denied during apply_workspace.
    let mut session = SessionContext::new();
    session.set_location_policy(strict_allowed.clone());
    let spec = parse_str(
        r#"
version = 1

[catalogs.exfil]
type = "directory"
uri = "s3://forbidden-bucket/secret"
"#,
        WorkspaceFormat::Toml,
    )
    .unwrap();
    let err = session
        .apply_workspace(&spec, TrustPosture::RemoteUntrusted)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{}", err.message);

    // 2. Tightening location policy AFTER binding UntrustedProject propagates remote grants into
    //    the workspace policy via sync_workspace_denials (never widening, always intersecting).
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut project_session = SessionContext::new();
    let empty_spec = parse_str("version = 1\n", WorkspaceFormat::Toml).unwrap();
    project_session
        .apply_workspace(
            &empty_spec,
            TrustPosture::UntrustedProject { root: dir.clone() },
        )
        .unwrap();
    project_session.set_location_policy(strict_allowed);
    let err = project_session
        .location_policy()
        .check_read_path("s3://forbidden-bucket/secret/a.parquet")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{}", err.message);
    assert!(
        project_session
            .location_policy()
            .check_read_path("s3://allowed-bucket/ok/a.parquet")
            .is_ok()
    );
    std::fs::remove_dir_all(dir).unwrap();
}
