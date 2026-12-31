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

use goose_io::HttpUrlPolicy;
use goose_lakehouse::mounts::AuthMode;
use goose_lakehouse::mounts::MountSpec;
use goose_lakehouse::test_utils::delegation::*;

#[tokio::test]
async fn expired_caller_is_rejected_before_catalog_passthrough() {
    let mut mount = MountSpec::new(
        "https://catalog.example",
        Some("lake".into()),
        [],
        &goose_io::LocationPolicy::default(),
    )
    .unwrap();
    mount.set_delegated_auth(Some(AuthMode::Passthrough));
    let caller = goose_io::test_utils::auth::caller_identity("test", "expired-fixture", 0);
    let error = mount.delegated_token(&caller).await.unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired);
}

#[test]
fn exchange_requires_https_outside_loopback() {
    let policy = HttpUrlPolicy::default();
    assert!(secure_url("http://127.0.0.1/token", policy).is_ok());
    let error = secure_url("http://identity.example/token", policy).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::AccessDenied);
}
