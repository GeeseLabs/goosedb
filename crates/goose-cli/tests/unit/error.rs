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

#[test]
fn human_errors_show_code_and_a_hint_that_matches_the_cause() {
    use api::diagnostic::format_agent_error;
    use api::diagnostic::format_human_error;
    // (code, message, expected hint fragment or None for no hint line)
    let cases: &[(ErrorCode, &str, Option<&str>)] = &[
        (
            ErrorCode::AccessDenied,
            "Cannot modify a read-only catalog",
            Some("read_only = false"),
        ),
        (
            ErrorCode::AccessDenied,
            "Cannot modify a read-only mounted table",
            Some("--profile"),
        ),
        (
            ErrorCode::AccessDenied,
            "Server is running in read-only mode; only read-only queries are allowed",
            Some("started with --read-only"),
        ),
        (
            ErrorCode::InvalidSql,
            "Cannot create table 'lake.t' in read-only catalog 'lake'",
            Some("read_only = false"),
        ),
        (
            ErrorCode::AccessDenied,
            "Read-only SQL session: Read-only guardrail: expected a query without writes or locks",
            Some("-w <Goosefile>"),
        ),
        (ErrorCode::AccessDenied, "Forbidden", Some("--token")),
        (
            ErrorCode::TableNotFound,
            "Table 'missing' not found",
            Some("SHOW TABLES"),
        ),
        (
            ErrorCode::QuotaExceeded,
            "Decompressed scan exceeds max_scan_bytes 4096",
            Some("raise limits.max_scan in Goosefile.toml"),
        ),
        // The catch-all hint for invalid SQL or CLI arguments adds nothing for a person.
        (ErrorCode::InvalidSql, "Invalid SQL predicate", None),
        (
            ErrorCode::InvalidRequest,
            "--detach requires exactly one SQL statement",
            None,
        ),
        // Read-only hints remain specific even when surfaced with InvalidRequest.
        (
            ErrorCode::InvalidRequest,
            "Cannot modify a read-only catalog",
            Some("read_only = false"),
        ),
        // Ownership-conflict and control-plane 404 hints guide directly to the right CLI
        // flags/commands.
        (
            ErrorCode::AccessDenied,
            "ownership conflict on table 'app.users': table is managed by 'postberg' (goose.managed_by=postberg), rejecting write from 'adhoc'",
            Some("--write-origin managed:<owner>"),
        ),
        (
            ErrorCode::TableNotFound,
            "HTTP 404 Not Found: Worker 'w-missing' is not registered",
            Some("goose flock workers"),
        ),
        (
            ErrorCode::TableNotFound,
            "HTTP 404 Not Found: Unknown job",
            Some("goose job list"),
        ),
        (
            ErrorCode::TableNotFound,
            "Job 'job_missing' not found",
            Some("goose job list"),
        ),
        // A message that already carries its own hint gets no second one.
        (
            ErrorCode::InvalidSql,
            "bad source\n  hint: use --where",
            None,
        ),
    ];
    let arg_err = CliError::invalid_arg("--idempotency-key cannot be empty");
    assert_eq!(arg_err.code, ErrorCode::InvalidRequest);
    assert_eq!(
        format_human_error(&arg_err),
        "error [invalid_request]: --idempotency-key cannot be empty"
    );
    let arg_json: serde_json::Value = serde_json::from_str(&format_agent_error(&arg_err)).unwrap();
    assert_eq!(arg_json["error"]["code"], "invalid_request");
    assert!(
        arg_json["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );
    for &(code, message, hint) in cases {
        let err = CliError::new(code, message);
        let human = format_human_error(&err);
        let first = human.lines().next().unwrap();
        assert_eq!(
            first,
            format!(
                "error [{}]: {}",
                code.as_str(),
                message.lines().next().unwrap()
            ),
            "{human}"
        );
        assert!(!human.starts_with('{'), "{human}");
        let hint_lines: Vec<_> = human
            .lines()
            .filter(|l| l.starts_with("  hint: "))
            .collect();
        match hint {
            Some(fragment) => {
                assert_eq!(hint_lines.len(), 1, "{human}");
                assert!(hint_lines[0].contains(fragment), "{human}");
                if message.to_ascii_lowercase().contains("read-only") {
                    assert!(!human.contains("--token"), "{human}");
                    // The JSON envelope classifies the same way.
                    let json: serde_json::Value =
                        serde_json::from_str(&format_agent_error(&err)).unwrap();
                    assert!(
                        json["error"]["hint"].as_str().unwrap().contains(fragment),
                        "{json}"
                    );
                }
            }
            None => assert!(
                hint_lines.len() <= usize::from(message.contains("hint:")),
                "{human}"
            ),
        }
    }
}
