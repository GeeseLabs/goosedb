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

use goose_common::error::ErrorCode;
use goose_common::error::IrError;

#[test]
fn error_code_roundtrip_http() {
    let cases = [
        (ErrorCode::InvalidSql, 1, 400),
        (ErrorCode::TableNotFound, 2, 404),
        (ErrorCode::AmbiguousColumn, 3, 400),
        (ErrorCode::TypeMismatch, 4, 400),
        (ErrorCode::Overflow, 5, 400),
        (ErrorCode::DivisionByZero, 6, 400),
        (ErrorCode::AuthRequired, 7, 401),
        (ErrorCode::AccessDenied, 15, 403),
        (ErrorCode::QuotaExceeded, 16, 429),
        (ErrorCode::Timeout, 17, 504),
        (ErrorCode::InvalidRequest, 18, 400),
        (ErrorCode::Conflict, 19, 409),
        (ErrorCode::CommitUnknown, 20, 500),
        (ErrorCode::NotSupported, 21, 400),
        (ErrorCode::CasConflict, 8, 409),
        (ErrorCode::Cancelled, 9, 409),
        (ErrorCode::MemoryLimitExceeded, 10, 507),
        (ErrorCode::Transport, 11, 503),
        (ErrorCode::DataCorruption, 12, 500),
        (ErrorCode::Expired, 13, 410),
        (ErrorCode::Internal, 14, 500),
    ];
    for (code, raw, status) in cases {
        assert_eq!(code.as_u8(), raw);
        assert_eq!(ErrorCode::from_u8(raw), Some(code));
        assert_eq!(code.http_status(), status);
        assert_eq!(ErrorCode::from_str_name(code.as_str()), Some(code));
    }
    assert_eq!(cases.len(), ErrorCode::ALL.len());
    assert_eq!(ErrorCode::from_u8(0), None);
    assert_eq!(ErrorCode::from_u8(22), None);
    assert_eq!(
        IrError::ambiguous_column("x").code(),
        ErrorCode::AmbiguousColumn
    );
    assert_eq!(
        IrError::division_by_zero("x").code(),
        ErrorCode::DivisionByZero
    );
    assert_eq!(IrError::overflow("x").code(), ErrorCode::Overflow);
}

#[test]
fn error_category_and_retryability_cover_all_codes() {
    use goose_common::error::ErrorCategory;
    use goose_common::error::ErrorContext;
    use goose_common::error::ErrorFrame;
    use goose_common::error::ErrorReport;
    use goose_common::error::sanitize_source_location;

    assert_eq!(ErrorCode::InvalidSql.category(), ErrorCategory::User);
    assert!(!ErrorCode::InvalidSql.is_retryable());
    assert_eq!(ErrorCode::InvalidRequest.category(), ErrorCategory::User);
    assert_eq!(ErrorCode::InvalidRequest.as_str(), "invalid_request");
    assert!(!ErrorCode::InvalidRequest.is_retryable());
    assert!(!ErrorCode::InvalidRequest.is_try_recoverable());
    assert_eq!(ErrorCode::AuthRequired.category(), ErrorCategory::User);
    assert_eq!(ErrorCode::AccessDenied.category(), ErrorCategory::User);
    assert_eq!(ErrorCode::QuotaExceeded.category(), ErrorCategory::Resource);
    assert!(ErrorCode::QuotaExceeded.is_retryable());
    assert_eq!(ErrorCode::Timeout.category(), ErrorCategory::Resource);
    assert_eq!(ErrorCode::Timeout.as_str(), "timeout");
    assert!(!ErrorCode::Timeout.is_retryable());
    assert!(!ErrorCode::Timeout.is_try_recoverable());
    assert_eq!(
        ErrorCode::MemoryLimitExceeded.category(),
        ErrorCategory::Resource
    );
    assert!(!ErrorCode::MemoryLimitExceeded.is_retryable());
    assert_eq!(ErrorCode::CasConflict.category(), ErrorCategory::Transient);
    assert!(ErrorCode::CasConflict.is_retryable());
    assert_eq!(ErrorCode::Conflict.category(), ErrorCategory::User);
    assert_eq!(ErrorCode::Conflict.as_str(), "conflict");
    assert_eq!(ErrorCode::Conflict.http_status(), 409);
    assert!(!ErrorCode::Conflict.is_retryable());
    assert_eq!(ErrorCode::Transport.category(), ErrorCategory::Transient);
    assert!(ErrorCode::Transport.is_retryable());
    assert_eq!(ErrorCode::Cancelled.category(), ErrorCategory::Transient);
    assert!(!ErrorCode::Cancelled.is_retryable());
    assert_eq!(ErrorCode::Expired.category(), ErrorCategory::User);
    assert_eq!(ErrorCode::DataCorruption.category(), ErrorCategory::Storage);
    assert!(!ErrorCode::DataCorruption.is_retryable());
    assert_eq!(ErrorCode::CommitUnknown.category(), ErrorCategory::Storage);
    assert_eq!(ErrorCode::CommitUnknown.as_str(), "commit_unknown");
    assert_eq!(ErrorCode::CommitUnknown.http_status(), 500);
    assert!(!ErrorCode::CommitUnknown.is_retryable());
    assert!(!ErrorCode::CommitUnknown.is_try_recoverable());
    assert_eq!(ErrorCode::Internal.category(), ErrorCategory::Internal);
    assert!(!ErrorCode::Internal.is_retryable());

    assert_eq!(
        sanitize_source_location("/home/dev/GooseDB/crates/goose-exec/src/engine.rs:42:7"),
        "crates/goose-exec/src/engine.rs:42:7"
    );
    assert_eq!(
        sanitize_source_location("C:\\work\\repo\\crates\\goose-io\\src\\pread.rs:10"),
        "crates/goose-io/src/pread.rs:10"
    );
    assert_eq!(
        sanitize_source_location("/opt/random/path/file.rs:99"),
        "file.rs:99"
    );

    let long_msg = "é".repeat(400);
    let mut report = ErrorReport::new(ErrorCode::Transport, &long_msg).with_context(ErrorContext {
        query_id: Some("q-42".into()),
        stage_id: Some(3),
        attempt: Some(1),
        worker_id: Some("10.0.0.2:9001".into()),
        operator: Some("HashJoin".into()),
    });
    for i in 0..24 {
        report.causes.push(ErrorFrame {
            code: ErrorCode::Transport,
            message: format!("frame {i}: {}", "x".repeat(600)),
            location: Some(format!(
                "/Users/secret/GooseDB/crates/goose-io/src/f{i}.rs:{i}"
            )),
        });
    }
    report.enforce_bounds();
    assert!(report.truncated);
    assert!(report.causes.len() <= goose_common::error::MAX_ERROR_CAUSE_FRAMES);
    assert!(report.message.len() <= goose_common::error::MAX_ERROR_FRAME_MESSAGE_BYTES * 4);
    assert!(report.estimated_bytes() <= goose_common::error::MAX_ERROR_REPORT_BYTES);
    assert!(
        report
            .causes
            .iter()
            .all(|f| f.location.as_deref().unwrap_or("").starts_with("crates/"))
    );
    let trace = report.format_trace();
    assert!(trace.contains("query=q-42"));
    assert!(trace.contains("stage=3"));
    assert!(trace.contains("worker=10.0.0.2:9001"));
    assert!(trace.contains("truncated"));

    // Oversized context and location fields must also be bounded so estimated_bytes stays
    // capped.
    let mut huge_ctx = ErrorReport::new(ErrorCode::Internal, "msg").with_context(ErrorContext {
        query_id: Some("q".repeat(10_000)),
        stage_id: Some(1),
        attempt: Some(0),
        worker_id: Some("w".repeat(10_000)),
        operator: Some("o".repeat(10_000)),
    });
    huge_ctx.causes.push(ErrorFrame {
        code: ErrorCode::Internal,
        message: "cause".into(),
        location: Some(format!("crates/{}.rs:1", "p".repeat(10_000))),
    });
    huge_ctx.enforce_bounds();
    assert!(huge_ctx.truncated);
    assert!(huge_ctx.estimated_bytes() <= goose_common::error::MAX_ERROR_REPORT_BYTES);
    assert!(
        huge_ctx.context.query_id.as_deref().unwrap().len()
            <= goose_common::error::MAX_ERROR_CONTEXT_FIELD_BYTES
    );
    assert!(
        huge_ctx.causes[0].location.as_deref().unwrap().len()
            <= goose_common::error::MAX_ERROR_CONTEXT_FIELD_BYTES
    );
}

#[test]
fn stability_docs_match_error_code_count_and_commit_unknown() {
    let en = include_str!("../../../../docs/reference/stability.md");
    let zh = include_str!("../../../../docs/zh/reference/stability.md");
    let expected_en = format!("{} `ErrorCode` names", ErrorCode::ALL.len());
    let expected_zh = format!("{} 个 `ErrorCode`", ErrorCode::ALL.len());
    assert!(
        en.contains(&expected_en),
        "docs/reference/stability.md must declare '{expected_en}'"
    );
    assert!(
        zh.contains(&expected_zh),
        "docs/zh/reference/stability.md must declare '{expected_zh}'"
    );
    assert!(
        en.contains("`commit_unknown`"),
        "docs/reference/stability.md must mention `commit_unknown`"
    );
    assert!(
        zh.contains("`commit_unknown`"),
        "docs/zh/reference/stability.md must mention `commit_unknown`"
    );
    // Verify ErrorCode::ALL has unique sequential discriminants 1..=len and unique names.
    let mut names = std::collections::BTreeSet::new();
    for (idx, &code) in ErrorCode::ALL.iter().enumerate() {
        assert_eq!(code.as_u8() as usize, idx + 1);
        assert!(names.insert(code.as_str()), "duplicate code {}", code);
    }
}
