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

use exn::Exn;
use goose_vector::IoError;

use super::protocol::WireMessage;
use super::*;

#[test]
fn corrupt_parquet_eof_is_data_corruption_not_transport() {
    let io_err = Exn::new(IoError::data_corruption(
        "Parquet error: EOF: Unexpected EOF while reading page",
    ));
    let err = DistributedError::from_io(io_err);
    assert_eq!(err.code, ErrorCode::DataCorruption);
    let wire = WireMessage::error(err.code, err.message.clone());
    let decoded = WireMessage::decode(&wire.encode()).unwrap();
    match decoded {
        WireMessage::Error { code, message, .. } => {
            assert_eq!(code, ErrorCode::DataCorruption);
            assert_eq!(message, err.message);
        }
        other => panic!("unexpected decoded message: {other:?}"),
    }
}

#[test]
fn wire_error_preserves_exn_report_and_decodes_legacy_frames() {
    use goose_ir::ErrorContext;

    let root = Exn::new(IoError::data_corruption("truncated parquet page"));
    let wrapped = root.raise(IoError::data_corruption("scan morsel failed"));
    let err = (*DistributedError::from_io(wrapped))
        .clone()
        .with_context(ErrorContext {
            query_id: Some("q-99".into()),
            stage_id: Some(2),
            attempt: Some(1),
            worker_id: Some("10.0.0.9:9001".into()),
            operator: Some("ParquetScan".into()),
        });
    let wire = WireMessage::from_distributed(err);
    let decoded = WireMessage::decode(&wire.encode()).unwrap();
    match decoded {
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            assert_eq!(code, ErrorCode::DataCorruption);
            assert_eq!(message, "scan morsel failed");
            let report = report.expect("structured error report preserved across wire");
            assert_eq!(report.code, ErrorCode::DataCorruption);
            assert_eq!(report.context.query_id.as_deref(), Some("q-99"));
            assert_eq!(report.context.stage_id, Some(2));
            assert_eq!(report.context.attempt, Some(1));
            assert_eq!(report.context.worker_id.as_deref(), Some("10.0.0.9:9001"));
            assert!(
                report.causes.len() >= 2,
                "expected exn cause chain frames, got {:?}",
                report.causes
            );
            assert!(
                report
                    .causes
                    .iter()
                    .any(|f| f.message.contains("truncated parquet page")),
                "root cause must survive wire roundtrip: {:?}",
                report.causes
            );
        }
        other => panic!("unexpected decoded message: {other:?}"),
    }

    // Legacy Error frame (without trailing report block) still decodes cleanly.
    let legacy = WireMessage::error(ErrorCode::Transport, "legacy peer error");
    let legacy_bytes = legacy.encode();
    match WireMessage::decode(&legacy_bytes).unwrap() {
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            assert_eq!(code, ErrorCode::Transport);
            assert_eq!(message, "legacy peer error");
            assert!(report.is_none());
        }
        other => panic!("unexpected decoded legacy message: {other:?}"),
    }
}
