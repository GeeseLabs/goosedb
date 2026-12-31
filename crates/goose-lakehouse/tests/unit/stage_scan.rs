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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::HttpUrlPolicy;
use goose_io::IoError;
use goose_io::LocationPolicy;
use goose_io::credentials::StorageCredentials;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::Schema;
use goose_lakehouse::IoStorageProvider;
use goose_lakehouse::format_spi::FormatDriver;
use goose_lakehouse::format_spi::FormatOpenContext;
use goose_lakehouse::format_spi::FormatRegistry;
use goose_lakehouse::format_spi::FormatStageContext;
use goose_lakehouse::test_utils::stage_scan::*;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;

#[derive(Debug)]
struct TestDriver(AtomicUsize);

impl FormatDriver for TestDriver {
    fn name(&self) -> &str {
        "test_source"
    }

    fn extensions(&self) -> &[&str] {
        &[]
    }

    fn open_table(
        &self,
        _ctx: &FormatOpenContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        exn::bail!(IoError::internal("Test driver requires a stage descriptor"));
    }

    fn decode_stage_source(
        &self,
        payload: &[u8],
        ctx: &FormatStageContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        assert_eq!(payload, b"test plan");
        assert_eq!(ctx.name, "scan");
        assert_eq!(ctx.schema.len(), 0);
        self.0.fetch_add(1, Ordering::Relaxed);
        exn::bail!(IoError::new(ErrorCode::Cancelled, "Reached test driver"));
    }
}

#[test]
fn stage_decode_enforces_worker_policy_before_calling_driver_and_prefers_worker_registry() {
    let host = GlobalContext::isolated().build();
    let _scope = host.enter();
    let global = Arc::new(TestDriver(AtomicUsize::new(0)));
    goose_lakehouse::LakehouseGlobalContext::of(&host)
        .format_registry()
        .register(global.clone())
        .unwrap();
    let local = Arc::new(TestDriver(AtomicUsize::new(0)));
    let registry = Arc::new(FormatRegistry::default());
    registry.register(local.clone()).unwrap();
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(goose_io::new_run_id());
    let creds = StorageCredentials::default()
        .with_location_policy(LocationPolicy::confined(vec![root.clone()]));
    let provider =
        IoStorageProvider::with_credentials(creds.clone()).with_format_registry(registry);
    let fallback_provider = IoStorageProvider::with_credentials(creds);
    let schema = Schema::new(vec![]);
    let blocked_path = std::env::temp_dir().join(goose_io::new_run_id());
    for denied in [
        "http://127.0.0.1/forbidden",
        "http://169.254.169.254/forbidden",
        blocked_path.to_str().unwrap(),
    ] {
        let wire = encode_custom_stage_source(
            "test_source",
            Some(denied),
            b"test plan",
            HttpUrlPolicy::default(),
        )
        .unwrap();
        let result = provider.decode_stage_source("scan", &schema, &wire, vec![], false);
        assert_eq!(result.err().unwrap().code, ErrorCode::AccessDenied);
    }
    let wire = encode_custom_stage_source(
        "test_source",
        Some(root.join("allowed").to_str().unwrap()),
        b"test plan",
        HttpUrlPolicy::default(),
    )
    .unwrap();
    assert_eq!(local.0.load(Ordering::Relaxed), 0);
    assert_eq!(global.0.load(Ordering::Relaxed), 0);
    let result = provider.decode_stage_source("scan", &schema, &wire, vec![], false);
    assert_eq!(result.err().unwrap().code, ErrorCode::Cancelled);
    assert_eq!(local.0.load(Ordering::Relaxed), 1);
    assert_eq!(global.0.load(Ordering::Relaxed), 0);
    let result = fallback_provider.decode_stage_source("scan", &schema, &wire, vec![], false);
    assert_eq!(result.err().unwrap().code, ErrorCode::Cancelled);
    assert_eq!(global.0.load(Ordering::Relaxed), 1);
}

#[test]
fn version_one_stage_scans_roundtrip_the_http_policy() {
    let json = br#"{"Range":{"start":0,"stop":3,"step":1,"unit":null,"inclusive":false}}"#;
    let scan = serde_json::from_slice::<IoStageScanPayload>(json).unwrap();
    for (http, tag) in [
        (HttpUrlPolicy::BlockMetadataAndLinkLocal, 0),
        (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, 1),
    ] {
        let mut expected = vec![1, 0, tag];
        expected.extend_from_slice(&(json.len() as u32).to_le_bytes());
        expected.extend_from_slice(json);
        expected.extend_from_slice(&0_u32.to_le_bytes());
        let encoded = encode_io_stage_scan(&scan, &[], http).unwrap();
        assert_eq!(encoded, expected);
        let (payload, blobs, policy) = decode_io_stage_scan(&encoded).unwrap();
        assert!(matches!(payload, IoStageScanPayload::Range(_)));
        assert!(blobs.is_empty());
        assert_eq!(policy, http);
    }
}

/// Empty file metrics are left out of the descriptor, and a descriptor that lists them
/// decodes to the same entry.
#[test]
fn iceberg_data_entries_omit_empty_metrics() {
    let entry = WireDataFileEntry {
        content: 0,
        file_path: "s3://warehouse/t/data/a.parquet".into(),
        file_format: "PARQUET".into(),
        partition: vec![],
        record_count: 10,
        file_size_in_bytes: 4096,
        column_sizes: vec![],
        value_counts: vec![],
        null_value_counts: vec![],
        nan_value_counts: vec![],
        lower_bounds: vec![(1, vec![0, 1])],
        upper_bounds: vec![],
        split_offsets: vec![],
        equality_ids: vec![],
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert_eq!(
        json,
        r#"{"content":0,"file_path":"s3://warehouse/t/data/a.parquet","file_format":"PARQUET","partition":[],"record_count":10,"file_size_in_bytes":4096,"lower_bounds":[[1,[0,1]]]}"#
    );
    let full = r#"{"content":0,"file_path":"s3://warehouse/t/data/a.parquet","file_format":"PARQUET","partition":[],"record_count":10,"file_size_in_bytes":4096,"column_sizes":[],"value_counts":[],"null_value_counts":[],"lower_bounds":[[1,[0,1]]],"upper_bounds":[],"split_offsets":[],"equality_ids":[],"referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null}"#;
    for encoded in [json.as_str(), full] {
        let decoded: WireDataFileEntry = serde_json::from_str(encoded).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
    }
}

mod custom_tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use goose_io::HttpUrlPolicy;
    use goose_ir::ErrorCode;
    use goose_lakehouse::test_utils::stage_scan::CUSTOM_STAGE_SCAN;
    use goose_lakehouse::test_utils::stage_scan::STAGE_HEADER_LEN;
    use goose_lakehouse::test_utils::stage_scan::custom::*;

    #[test]
    fn custom_stage_codec_roundtrip_rejects_truncation_and_trailing_bytes() {
        let options = BTreeMap::from([("projection".to_owned(), "α, β".to_owned())]);
        let blobs = [Bytes::from_static(b"footer"), Bytes::new()];
        for (http, tag) in [
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, 0),
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, 1),
        ] {
            let wire = encode_custom_stage_source_with_options(
                "bcol",
                Some("s3://bucket/part.bcol"),
                &options,
                b"split\0payload",
                &blobs,
                http,
            )
            .unwrap();
            assert_eq!(wire[..STAGE_HEADER_LEN], [1, CUSTOM_STAGE_SCAN, tag]);
            let (scan, decoded_blobs) =
                decode_custom_stage_scan(&wire[STAGE_HEADER_LEN..]).unwrap();
            assert_eq!(scan.driver, "bcol");
            assert_eq!(scan.location.as_deref(), Some("s3://bucket/part.bcol"));
            assert_eq!(scan.options, options);
            assert_eq!(scan.payload.as_ref(), b"split\0payload");
            assert_eq!(decoded_blobs, blobs);
            for len in STAGE_HEADER_LEN..wire.len() {
                assert_eq!(
                    decode_custom_stage_scan(&wire[STAGE_HEADER_LEN..len])
                        .unwrap_err()
                        .code,
                    ErrorCode::DataCorruption
                );
            }
            let mut trailing = wire;
            trailing.push(0);
            assert_eq!(
                decode_custom_stage_scan(&trailing[STAGE_HEADER_LEN..])
                    .unwrap_err()
                    .code,
                ErrorCode::DataCorruption
            );
        }
    }

    #[test]
    fn custom_stage_codec_rejects_untrusted_fields_and_duplicate_options() {
        let raw = encode_custom_stage_source("bcol", None, b"", HttpUrlPolicy::default()).unwrap();
        let wire = &raw[STAGE_HEADER_LEN..];
        // One u32 at each length/count field. Test that even in a short frame no
        // unbounded allocation is attempted for an oversized declaration.
        for offset in [0, 8, 12, 16, 20] {
            let mut invalid = wire.to_vec();
            invalid[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert_eq!(
                decode_custom_stage_scan(&invalid).unwrap_err().code,
                ErrorCode::DataCorruption
            );
        }
        for first_byte in [b'B', b'/', 0xff] {
            let mut invalid = wire.to_vec();
            invalid[4] = first_byte;
            assert_eq!(
                decode_custom_stage_scan(&invalid).unwrap_err().code,
                ErrorCode::DataCorruption
            );
        }

        let mut duplicate = wire[..12].to_vec();
        put_len(&mut duplicate, 2);
        for value in [b"one", b"two"] {
            put_bytes(&mut duplicate, b"key");
            put_bytes(&mut duplicate, value);
        }
        duplicate.extend_from_slice(&wire[16..]);
        assert_eq!(
            decode_custom_stage_scan(&duplicate).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    #[test]
    fn custom_stage_codec_checks_all_encode_limits() {
        let http = HttpUrlPolicy::default();
        let options = (0..=MAX_CUSTOM_OPTIONS)
            .map(|n| (n.to_string(), String::new()))
            .collect();
        let long_location = "a".repeat(MAX_CUSTOM_LOCATION_LEN + 1);
        for location in [Some(""), Some(long_location.as_str())] {
            assert!(encode_custom_stage_source("bcol", location, &[], http).is_err());
        }
        assert!(encode_custom_stage_source("parquet", None, b"", http).is_err());
        assert!(
            encode_custom_stage_source_with_options("bcol", None, &options, &[], &[], http)
                .is_err()
        );
        let blobs = vec![Bytes::new(); MAX_CUSTOM_STAGE_BLOBS + 1];
        assert!(
            encode_custom_stage_source_with_options(
                "bcol",
                None,
                &BTreeMap::new(),
                &[],
                &blobs,
                http
            )
            .is_err()
        );
        let big = vec![0; MAX_CUSTOM_STAGE_PAYLOAD_BYTES + 1];
        assert!(encode_custom_stage_source("bcol", None, &big, http).is_err());
        let blobs = [Bytes::from(big)];
        let body = &blobs[0][..MAX_CUSTOM_STAGE_PAYLOAD_BYTES];
        assert!(
            encode_custom_stage_source_with_options(
                "bcol",
                None,
                &BTreeMap::new(),
                body,
                &blobs,
                http
            )
            .is_err()
        );
    }
}
