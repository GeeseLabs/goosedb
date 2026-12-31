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

//! Consolidated boundary and negative-path contract tests for Iceberg snapshot selector error
//! classification, OpenDAL storage failure formatting/classification, and Goosefile config errors.

use std::collections::HashMap;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpListener;

use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::opendal_store::map_opendal_error;
use goose_ir::ErrorCode;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::IcebergSnapshotSelector;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::plan_data_compaction_location;
use goose_lakehouse::workspace::WorkspaceFormat;
use goose_lakehouse::workspace::parse_str;
use opendal::ErrorKind;

#[test]
fn iceberg_snapshot_resolution_distinguishes_caller_sql_errors_from_metadata_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let corrupt_current_path = dir.path().join("corrupt_current.metadata.json");
    std::fs::write(
        &corrupt_current_path,
        r#"{
            "format-version": 2,
            "table-uuid": "11111111-1111-4111-8111-111111111111",
            "location": "file:///tmp/tbl",
            "last-sequence-number": 1,
            "last-updated-ms": 1700000000000,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": 999,
            "snapshots": [
                {"snapshot-id": 100, "sequence-number": 1, "timestamp-ms": 1700000000000, "manifest-list": "file:///tmp/tbl/metadata/snap-100.avro", "summary": {"operation": "append"}}
            ],
            "refs": {
                "good_branch": {"snapshot-id": 100, "type": "branch"},
                "dangling_branch": {"snapshot-id": 888, "type": "branch"},
                "dangling_tag": {"snapshot-id": 777, "type": "tag"}
            }
        }"#,
    )
    .unwrap();

    let meta = IcebergTableMetadata::load_from_file(&corrupt_current_path).unwrap();

    // Valid explicit snapshot ID & valid ref succeed.
    assert_eq!(
        meta.resolve_snapshot(Some(100))
            .unwrap()
            .unwrap()
            .snapshot_id,
        100
    );
    assert_eq!(
        meta.resolve_selector(IcebergSnapshotSelector::Branch("good_branch".into()))
            .unwrap()
            .unwrap()
            .snapshot_id,
        100
    );

    // Caller-requested missing snapshot ID, negative ID, and missing branch/tag -> InvalidSql.
    for bad_caller in [
        meta.resolve_snapshot(Some(404)).unwrap_err(),
        meta.resolve_snapshot(Some(-1)).unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::SnapshotId(404))
            .unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Branch("missing_branch".into()))
            .unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Tag("missing_tag".into()))
            .unwrap_err(),
    ] {
        assert_eq!(bad_caller.code, ErrorCode::InvalidSql, "{bad_caller}");
    }

    // Dangling `current-snapshot-id` (`None` / `Current` / implicit `main`) and dangling
    // metadata refs -> DataCorruption.
    for corrupted in [
        meta.resolve_snapshot(None).unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Current)
            .unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Branch("main".into()))
            .unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Branch("dangling_branch".into()))
            .unwrap_err(),
        meta.resolve_selector(IcebergSnapshotSelector::Tag("dangling_tag".into()))
            .unwrap_err(),
    ] {
        assert_eq!(corrupted.code, ErrorCode::DataCorruption, "{corrupted}");
    }
}

#[test]
fn opendal_error_formatting_and_nonexistent_bucket_compaction_classification() {
    let cases = [
        (
            ErrorKind::ConfigInvalid,
            r#"ConfigInvalid (permanent) at List, context: { uri: https://s3.amazonaws.com/missing-bkt/t/metadata/, response: Parts { status: 404, version: HTTP/1.1, headers: {"x-amz-request-id": "SECRET1"} }, service: s3, path: t/metadata/ } => S3Error { code: "NoSuchBucket", message: "The specified bucket does not exist", resource: "", request_id: "SECRET1" }"#,
            ErrorCode::TableNotFound,
            "NoSuchBucket: The specified bucket does not exist",
        ),
        (
            ErrorKind::ConfigInvalid,
            r#"ConfigInvalid (permanent) at stat, context: { service: azblob, path: p } => AzblobError { code: "ContainerNotFound", message: "The specified container does not exist." }"#,
            ErrorCode::TableNotFound,
            "ContainerNotFound: The specified container does not exist.",
        ),
        (
            ErrorKind::PermissionDenied,
            r#"PermissionDenied (permanent) at read, context: { service: s3, path: f.parquet } => S3Error { code: "InvalidAccessKeyId", message: "The AWS Access Key Id you provided does not exist in our records.", resource: "", request_id: "REQ2" }"#,
            ErrorCode::AuthRequired,
            "InvalidAccessKeyId: The AWS Access Key Id you provided does not exist",
        ),
        (
            ErrorKind::PermissionDenied,
            r#"PermissionDenied (permanent) at read, context: { service: s3 } => S3Error { code: "ExpiredToken", message: "The provided token has expired.", resource: "", request_id: "REQ3" }"#,
            ErrorCode::Expired,
            "ExpiredToken: The provided token has expired.",
        ),
        (
            ErrorKind::Unexpected,
            r#"Unexpected (permanent) at read => <Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"#,
            ErrorCode::TableNotFound,
            "NoSuchKey: The specified key does not exist.",
        ),
        (
            ErrorKind::ConfigInvalid,
            "endpoint scheme must be http or https",
            ErrorCode::InvalidRequest,
            "endpoint scheme must be http or https",
        ),
    ];

    for (kind, raw_msg, expected_code, expected_substr) in cases {
        let err = map_opendal_error(
            opendal::Error::new(kind, raw_msg),
            "list",
            "s3://demo-bucket/tbl",
        );
        assert_eq!(err.code, expected_code, "raw={raw_msg} -> {err}");
        assert!(
            err.message.contains(expected_substr),
            "expected '{expected_substr}' in '{}'",
            err.message
        );
        for leaked in [
            "context: {",
            "response: Parts",
            "S3Error {",
            "AzblobError {",
            "SECRET1",
        ] {
            assert!(
                !err.message.contains(leaked),
                "leaked debug structure '{leaked}' in '{}'",
                err.message
            );
        }
    }

    // End-to-end live OpenDAL S3 transport returning 404 NoSuchBucket XML during Iceberg
    // maintenance (`OPTIMIZE TABLE 's3://nonexistent-bucket/...'`).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut reader = BufReader::new(&stream);
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            loop {
                let mut hdr = String::new();
                if reader.read_line(&mut hdr).unwrap_or(0) == 0 || hdr == "\r\n" {
                    break;
                }
            }
            let xml = concat!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
                "<Error><Code>NoSuchBucket</Code>",
                "<Message>The specified bucket does not exist</Message>",
                "<BucketName>nonexistent-bucket</BucketName>",
                "<RequestId>REQ-404</RequestId></Error>"
            );
            let resp = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/xml\r\nx-amz-request-id: REQ-404\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                xml.len(),
                xml
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let creds = StorageCredentials::from_properties(
        "s3://nonexistent-bucket",
        HashMap::from([
            ("s3.endpoint".into(), endpoint),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.access-key-id".into(), "AKIAIOSFODNN7EXAMPLE".into()),
            (
                "s3.secret-access-key".into(),
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            ),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap();

    let compact_err = plan_data_compaction_location(
        "s3://nonexistent-bucket/events",
        &DataCompactionConfig::default(),
        &creds,
    )
    .unwrap_err();
    server.join().unwrap();

    assert_eq!(compact_err.code, ErrorCode::TableNotFound, "{compact_err}");
    assert!(
        compact_err.message.contains("NoSuchBucket"),
        "{compact_err}"
    );
    assert!(
        !compact_err.message.contains("context: {") && !compact_err.message.contains("S3Error {"),
        "raw OpenDAL Debug struct leaked: {compact_err}"
    );
}

#[test]
fn workspace_parse_errors_use_invalid_request_and_pinpoint_auth_fields() {
    let bad_auth = r#"
[auth.s3_creds]
type = "s3"
access_key_id = { literal = "AKIA_TOP_SECRET_1" }
secret_access_key = { literal = "SUPER_SECRET_VALUE_2" }
region = "us-east-1"
scope = ["s3://bucket"]
"#;
    let err = parse_str(bad_auth, WorkspaceFormat::Toml).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest, "{err}");
    assert!(
        err.message.contains("auth.s3_creds.scope"),
        "expected auth.s3_creds.scope path in '{err}'"
    );
    assert!(
        !err.message.contains("AKIA_TOP_SECRET_1") && !err.message.contains("SUPER_SECRET_VALUE_2"),
        "secret leaked in '{err}'"
    );

    let access_err =
        parse_str("[access]\ndefault_deny = true\n", WorkspaceFormat::Toml).unwrap_err();
    assert_eq!(access_err.code, ErrorCode::InvalidRequest, "{access_err}");
    assert!(
        access_err
            .message
            .contains("goose.toml ([auth.catalogs.*])")
            && !access_err
                .message
                .contains("server.toml ([access] / policies_dir)"),
        "{access_err}"
    );
}
