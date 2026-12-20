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

use api::error::*;
use goose_cli::test_utils as api;
use goose_ir::ErrorCode;

#[test]
fn structured_http_codes_override_proxy_status_fallback() {
    assert_eq!(
        CliError::from_code_or_status(Some("table_not_found"), 400, "missing").code,
        ErrorCode::TableNotFound
    );
    assert_eq!(
        CliError::from_code_or_status(Some("new_code"), 403, "denied").code,
        ErrorCode::AccessDenied
    );
    assert_eq!(
        CliError::from_code_or_status(Some("invalid_request"), 400, "bad body").code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        CliError::from_code_or_status(None, 502, "upstream").code,
        ErrorCode::Transport
    );
}
