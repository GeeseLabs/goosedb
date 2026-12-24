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

use goose_exec::ProfileHashAggMode;
use goose_exec::ProfileOperatorKind;
use goose_exec::ProfileRuntimeFilterMeta;
use goose_exec::config::StageSplitPolicy;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::test_utils::ext::*;

use super::*;
use crate::planner::PhysicalPlan;

#[test]
fn optional_fields_reject_invalid_presence_bytes() {
    for tag in [2, 255] {
        let bytes = [tag, 42];
        let mut reader = BufReader::new(&bytes);
        assert!(reader.read_opt(BufReader::u8).is_err());
    }
}

#[test]
fn owned_committed_response_keeps_its_socket_buffer_through_forwarding() {
    // 1. StageResultBatch keeps the socket buffer pointer intact through clone/payload_parts.
    let result_frame = vec![WireMessage::RESULT_BATCH_TAG, 3, 0, 0, 0, 11, 13, 17];
    let original_body = result_frame[5..].as_ptr();
    let message = WireMessage::decode_owned(result_frame).unwrap();
    let forwarded = message.clone();
    drop(message);
    let (header, body) = forwarded.payload_parts();
    assert_eq!(header, [WireMessage::RESULT_BATCH_TAG, 3, 0, 0, 0]);
    let [body] = body[..] else {
        panic!("expected one result body")
    };
    assert_eq!(body, [11, 13, 17]);
    assert_eq!(body.as_ptr(), original_body);

    // 2. FetchShuffleChunkReply slices each returned chunk directly from the socket buffer.
    let mut fetch_frame = Vec::new();
    fetch_frame.push(WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG);
    fetch_frame.extend_from_slice(&42u64.to_le_bytes()); // next_offset
    fetch_frame.push(0); // FetchStatus::Data
    fetch_frame.extend_from_slice(&2u32.to_le_bytes()); // 2 chunks
    fetch_frame.extend_from_slice(&3u32.to_le_bytes());
    let chunk0_off = fetch_frame.len();
    fetch_frame.extend_from_slice(&[11, 13, 17]);
    fetch_frame.extend_from_slice(&2u32.to_le_bytes());
    let chunk1_off = fetch_frame.len();
    fetch_frame.extend_from_slice(&[19, 23]);
    let ptr0 = fetch_frame[chunk0_off..].as_ptr();
    let ptr1 = fetch_frame[chunk1_off..].as_ptr();
    let WireMessage::FetchShuffleChunkReply { resp } =
        WireMessage::decode_owned(fetch_frame).unwrap()
    else {
        panic!("expected FetchShuffleChunkReply");
    };
    assert_eq!(resp.next_offset, 42);
    assert_eq!(resp.chunks.len(), 2);
    assert_eq!(&*resp.chunks[0], &[11, 13, 17]);
    assert_eq!(&*resp.chunks[1], &[19, 23]);
    assert_eq!(resp.chunks[0].as_ptr(), ptr0);
    assert_eq!(resp.chunks[1].as_ptr(), ptr1);

    // 3. FetchShuffleBatchReply slices chunks across multiple responses from the socket buffer.
    let mut batch_frame = Vec::new();
    batch_frame.push(WireMessage::FETCH_SHUFFLE_BATCH_REPLY_TAG);
    batch_frame.extend_from_slice(&2u32.to_le_bytes()); // 2 responses
    // resp 0: 1 chunk
    batch_frame.extend_from_slice(&100u64.to_le_bytes());
    batch_frame.push(1); // FetchStatus::Eof
    batch_frame.extend_from_slice(&1u32.to_le_bytes());
    batch_frame.extend_from_slice(&3u32.to_le_bytes());
    let b0_off = batch_frame.len();
    batch_frame.extend_from_slice(&[29, 31, 37]);
    // resp 1: 0 chunks, then 1 chunk in resp 2? Just test 1 chunk in resp 1 as well.
    batch_frame.extend_from_slice(&200u64.to_le_bytes());
    batch_frame.push(0); // FetchStatus::MoreData
    batch_frame.extend_from_slice(&1u32.to_le_bytes());
    batch_frame.extend_from_slice(&2u32.to_le_bytes());
    let b1_off = batch_frame.len();
    batch_frame.extend_from_slice(&[41, 43]);
    let b0_ptr = batch_frame[b0_off..].as_ptr();
    let b1_ptr = batch_frame[b1_off..].as_ptr();
    let WireMessage::FetchShuffleBatchReply { resps } =
        WireMessage::decode_owned(batch_frame).unwrap()
    else {
        panic!("expected FetchShuffleBatchReply");
    };
    assert_eq!(resps.len(), 2);
    assert_eq!(resps[0].next_offset, 100);
    assert_eq!(&*resps[0].chunks[0], &[29, 31, 37]);
    assert_eq!(resps[0].chunks[0].as_ptr(), b0_ptr);
    assert_eq!(resps[1].next_offset, 200);
    assert_eq!(&*resps[1].chunks[0], &[41, 43]);
    assert_eq!(resps[1].chunks[0].as_ptr(), b1_ptr);
}

#[test]
fn builtin_sink_formats_roundtrip_the_wire_layout() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    for format in [
        SinkFormat::Parquet,
        SinkFormat::Iceberg,
        SinkFormat::Jsonl,
        SinkFormat::Csv,
        SinkFormat::Goose,
        SinkFormat::Memory,
    ] {
        for encoding in [None, Some("plain")] {
            let mut spec = SinkSpec::new("out", format.clone(), SinkWriteMode::Overwrite);
            if let Some(enc) = encoding {
                spec.options = spec.options.with_column_encoding("a", enc);
            }
            let mut writer = BufWriter::new();
            encode_sink_spec(&mut writer, &spec);
            let mut reader = BufReader::new(&writer.buf);
            assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec, "{format}");
            assert_eq!(reader.remaining(), 0);
        }
    }
}

#[test]
fn catalog_sink_keeps_the_pinned_base_in_the_worker_plan() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    let mut spec = SinkSpec::new(
        "s3://bucket/lake/t",
        SinkFormat::Iceberg,
        SinkWriteMode::Append,
    );
    spec.options.explicit_location = true;
    spec.options.iceberg_catalog = Some(Box::new(goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: "s3://bucket/lake".into(),
        namespace: vec!["sales".into()],
        name: "t".into(),
        base: Some((
            "commit-1".into(),
            "s3://bucket/lake/t/metadata/v1.metadata.json".into(),
        )),
    }));
    let mut writer = BufWriter::new();
    encode_sink_spec(&mut writer, &spec);
    let mut reader = BufReader::new(&writer.buf);
    assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec);
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn iceberg_partition_layout_round_trips_in_worker_plans() {
    use goose_ir::plan::IcebergTemporalType;

    let mut spec = goose_ir::SinkSpec::new(
        "out",
        goose_ir::SinkFormat::Iceberg,
        goose_ir::SinkWriteMode::Append,
    );
    spec.options
        .iceberg_partitions
        .push(goose_ir::PartitionConfig {
            source_col: "t".into(),
            partition_field_name: "slot".into(),
            transform: goose_ir::PartitionTransform::Bucket(31),
        });
    spec.options.iceberg_base_spec_id = Some(42);
    spec.options.iceberg_base_table_uuid = Some("table-uuid".into());
    spec.options.iceberg_temporal_columns = [
        ("t".into(), IcebergTemporalType::Time),
        ("ts".into(), IcebergTemporalType::Timestamptz),
        ("local_ts".into(), IcebergTemporalType::Timestamp),
    ]
    .into();
    spec.options.iceberg_catalog = Some(Box::new(goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: "lake".into(),
        namespace: vec!["sales".into()],
        name: "out".into(),
        base: Some(("commit-1".into(), "out/metadata/v1.metadata.json".into())),
    }));
    spec.options = spec.options.with_column_compression("t", "zstd");
    for format in ["parquet", "goose"] {
        spec.options.format_options = [("write.format.default".into(), format.into())].into();
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, &spec);
        let mut reader = BufReader::new(&writer.buf);
        assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec);
        assert_eq!(reader.remaining(), 0);
    }
    for (key, value) in [("unknown", "goose"), ("write.format.default", "invalid")] {
        spec.options.format_options = [(key.into(), value.into())].into();
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, &spec);
        assert_eq!(
            decode_sink_spec(&mut BufReader::new(&writer.buf))
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::DataCorruption
        );
    }
}

#[test]
fn column_options_reject_invalid_counts_lengths_and_duplicates() {
    use goose_ir::ColumnWriteOptions;
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let reject = |entries: Vec<(String, Option<&str>, Option<&str>)>| {
        let mut spec = SinkSpec::new("out", SinkFormat::Parquet, SinkWriteMode::Append);
        for (column, enc, codec) in entries {
            spec.options.column_options.insert(
                column,
                ColumnWriteOptions {
                    encoding: enc.map(str::to_owned),
                    compression: codec.map(str::to_owned),
                },
            );
        }
        let mut payload = BufWriter::new();
        encode_sink_spec(&mut payload, &spec);
        assert_eq!(
            decode_sink_spec(&mut BufReader::new(&payload.buf))
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption
        );
    };

    // Corrupted UTF-8 in a column option name is rejected by rkyv bytecheck.
    let mut valid = SinkSpec::new("out", SinkFormat::Parquet, SinkWriteMode::Append);
    valid.options = valid.options.with_column_encoding("col_utf8", "plain");
    let mut invalid_utf8 = BufWriter::new();
    encode_sink_spec(&mut invalid_utf8, &valid);
    let pos = invalid_utf8
        .buf
        .windows(8)
        .position(|w| w == b"col_utf8")
        .unwrap();
    invalid_utf8.buf[pos] = 0xff;
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&invalid_utf8.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    // Duplicate column keys introduced by wire tampering are rejected by UniqueBTreeMap.
    let mut dup_spec = SinkSpec::new("out", SinkFormat::Parquet, SinkWriteMode::Append);
    dup_spec.options = dup_spec
        .options
        .with_column_encoding("alpha", "plain")
        .with_column_compression("gamma", "zstd");
    let mut dup_wire = BufWriter::new();
    encode_sink_spec(&mut dup_wire, &dup_spec);
    let dup_at = dup_wire.buf.windows(5).position(|w| w == b"gamma").unwrap();
    dup_wire.buf[dup_at..dup_at + 5].copy_from_slice(b"alpha");
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&dup_wire.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    reject(
        (0..4097)
            .map(|i| (format!("column{i}"), Some("plain"), None))
            .collect(),
    );
    reject(
        (0..1024)
            .map(|i| (format!("{i:01024}"), Some("plain"), None))
            .collect(),
    );
    reject(vec![(String::new(), Some("plain"), None)]);
    reject(vec![("x".repeat(1025), Some("plain"), None)]);
    reject(vec![("id".into(), None, None)]);
    reject(vec![("id".into(), Some(""), None)]);
    let long_codec = "x".repeat(129);
    reject(vec![("id".into(), None, Some(long_codec.as_str()))]);
}

#[test]
fn custom_sink_format_roundtrips_and_rejects_invalid_wire_data() {
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let format = SinkFormat::from_str_or_custom(" BCOL-2 ").unwrap();
    assert_eq!(format.custom_driver(), Some("bcol-2"));
    let mut spec = SinkSpec::new("out", format, SinkWriteMode::Append);
    spec.options = spec
        .options
        .with_column_encoding("a", "custom")
        .with_column_compression("a", "none")
        .with_column_compression("b", "zstd");
    spec.options.format_options =
        [("alpha".into(), "1".into()), ("gamma".into(), "二".into())].into();
    let mut writer = BufWriter::new();
    encode_sink_spec(&mut writer, &spec);
    let mut reader = BufReader::new(&writer.buf);
    assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec);
    assert_eq!(reader.remaining(), 0);
    for len in 0..writer.buf.len() {
        assert!(decode_sink_spec(&mut BufReader::new(&writer.buf[..len])).is_err());
    }

    let duplicate = writer
        .buf
        .windows(5)
        .position(|window| window == b"gamma")
        .unwrap();
    writer.buf[duplicate..duplicate + 5].copy_from_slice(b"alpha");
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&writer.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    for invalid_name in [
        "",
        "BCOL",
        "bad/name",
        "parquet",
        "json",
        "tsv",
        "range",
        "generate_series",
        &"x".repeat(65),
    ] {
        spec.format = SinkFormat::Custom(invalid_name.into());
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, &spec);
        assert_eq!(
            decode_sink_spec(&mut BufReader::new(&writer.buf))
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption,
            "{invalid_name:?}"
        );
    }
}

#[test]
fn custom_sink_options_enforce_wire_limits() {
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let mut spec = SinkSpec::new(
        "out",
        SinkFormat::Custom("bcol".into()),
        SinkWriteMode::Append,
    );
    let roundtrip = |spec: &SinkSpec| {
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, spec);
        decode_sink_spec(&mut BufReader::new(&writer.buf))
    };

    spec.options.format_options = [("x".repeat(1024), "x".repeat(64 * 1024))].into();
    assert_eq!(roundtrip(&spec).unwrap(), spec);
    for options in [
        [(String::new(), "valid".into())].into_iter().collect(),
        [("x".repeat(1025), String::new())].into_iter().collect(),
        [("valid".into(), "x".repeat(64 * 1024 + 1))]
            .into_iter()
            .collect(),
        (0..129).map(|i| (i.to_string(), String::new())).collect(),
        (0..16)
            .map(|i| (i.to_string(), "x".repeat(64 * 1024)))
            .collect(),
    ] {
        spec.options.format_options = options;
        assert_eq!(
            roundtrip(&spec).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    spec.format = SinkFormat::Parquet;
    spec.options.format_options = [("valid".into(), "value".into())].into();
    assert_eq!(
        roundtrip(&spec).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}

#[test]
fn sink_plan_displays_sorted_keys_without_option_values() {
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let mut spec = SinkSpec::new(
        "out",
        SinkFormat::Custom("bcol".into()),
        SinkWriteMode::Append,
    );
    spec.options.format_options = [
        ("mode".into(), "private-setting".into()),
        ("access".into(), "opaque-setting".into()),
    ]
    .into();
    let logical = LogicalPlan::empty(Schema::empty());
    let physical = PhysicalPlan::Sink {
        input: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::empty(),
        }),
        spec: spec.clone(),
    };
    for tree in [spec.display_tree(&logical), physical.display_tree()] {
        assert!(tree.contains("format=bcol"));
        assert!(tree.contains("format_options=[\"access\", \"mode\"]"));
        assert!(!tree.contains("setting"));
    }
}

mod scan_projection_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;

    use super::*;

    #[test]
    fn stage_requests_roundtrip_split_policy() {
        let plan = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![]),
        };
        let policy = |all_loopback, replay_off_owner| {
            Some(StageSplitPolicy {
                worker_ring: vec![101, 83].into(),
                replay_off_owner,
                all_loopback,
                base_morsel_size: 3072,
                target_morsel_bytes: 7 << 20,
                target_drivers: 6,
                work_lease: None,
                extended_scan_blooms: Vec::new(),
                result_page_inline_threshold_bytes: None,
            })
        };
        for split_policy in [
            None,
            policy(false, false),
            policy(true, false),
            policy(false, true),
            policy(true, true),
        ] {
            for tag in [
                goose_ir::TenantTag::default(),
                goose_ir::TenantTag::new("default", 300).unwrap(),
                goose_ir::TenantTag::new("ops/team", 90).unwrap(),
            ] {
                let _scope = tag.enter();
                let requests = [
                    WireMessage::RunStage {
                        stream_results: false,
                        attempt: None,
                        job_id: 12,
                        stage_id: 1,
                        worker_id: 0,
                        num_workers: 2,
                        plan: Arc::new(plan.clone()),
                        stage_scans: vec![],
                        incoming_shuffle: None,
                        incoming_object_store_exchanges: vec![],
                        incoming_exchanges: vec![],
                        split_policy: split_policy.clone(),
                        memory_limit_bytes: Some(17),
                        deadline: goose_vector::QueryDeadline::after_ms(Some(37)),
                        query_deadline: goose_vector::QueryDeadline::after_ms(Some(37)),
                        tenant: goose_ir::TenantTag::current(),
                        max_scan_bytes: None,
                        outgoing: None,
                    },
                    WireMessage::RunSinkStage {
                        job_id: 12,
                        stage_id: 1,
                        worker_id: 0,
                        num_workers: 2,
                        plan: Arc::new(plan.clone()),
                        stage_scans: vec![],
                        incoming_shuffle: None,
                        incoming_object_store_exchanges: vec![],
                        incoming_exchanges: vec![],
                        split_policy: split_policy.clone(),
                        memory_limit_bytes: Some(17),
                        deadline: goose_vector::QueryDeadline::after_ms(Some(37)),
                        tenant: goose_ir::TenantTag::current(),
                        max_scan_bytes: None,
                        run_id: "test".into(),
                        sink_credentials: vec![],
                    },
                ];
                for request in requests {
                    let data = request.encode();
                    let decoded = WireMessage::decode(&data).unwrap();
                    assert_eq!(decoded.stage_tenant(), tag);
                    if !tag.is_default() {
                        let end = data.len() - 8 - tag.id().len();
                        assert_eq!(
                            WireMessage::decode(&data[..end]).unwrap_err().code,
                            goose_ir::ErrorCode::DataCorruption
                        );
                        let mut invalid = data.clone();
                        let at = invalid.len() - 4;
                        invalid[at..].copy_from_slice(&0u32.to_le_bytes());
                        assert_eq!(
                            WireMessage::decode(&invalid).unwrap_err().code,
                            goose_ir::ErrorCode::DataCorruption
                        );
                    }
                    match &decoded {
                        WireMessage::RunStage {
                            split_policy: actual,
                            ..
                        }
                        | WireMessage::RunSinkStage {
                            split_policy: actual,
                            ..
                        } => assert_eq!(actual, &split_policy),
                        _ => panic!("unexpected stage request"),
                    }
                    assert!(
                        decoded
                            .stage_deadline()
                            .remaining_ms()
                            .is_some_and(|ms| ms <= 37)
                    );
                }
            }
        }
    }

    #[test]
    fn a_recovery_attempt_carries_the_query_deadline_beside_its_own() {
        let plan = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![]),
        };
        let stage = |deadline, query_deadline, tenant| WireMessage::RunStage {
            stream_results: false,
            attempt: None,
            job_id: 12,
            stage_id: 1,
            worker_id: 0,
            num_workers: 2,
            plan: Arc::new(plan.clone()),
            stage_scans: vec![],
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            split_policy: None,
            memory_limit_bytes: None,
            deadline,
            query_deadline,
            tenant,
            max_scan_bytes: None,
            outgoing: None,
        };
        let attempt = goose_vector::QueryDeadline::after_ms(Some(3_000));
        for tenant in [
            goose_ir::TenantTag::default(),
            goose_ir::TenantTag::new("ops/team", 90).unwrap(),
        ] {
            for query in [Some(600_000), None] {
                let query_deadline = goose_vector::QueryDeadline::after_ms(query);
                let decoded =
                    WireMessage::decode(&stage(attempt, query_deadline, tenant.clone()).encode())
                        .unwrap();
                assert!(
                    decoded
                        .stage_deadline()
                        .remaining_ms()
                        .is_some_and(|ms| ms <= 3_000)
                );
                match query {
                    Some(_) => assert!(
                        decoded
                            .query_deadline()
                            .remaining_ms()
                            .is_some_and(|ms| ms > 3_000 && ms <= 600_000)
                    ),
                    None => assert_eq!(decoded.query_deadline().remaining_ms(), None),
                }
                assert_eq!(decoded.stage_tenant(), tenant);
            }
            // A first attempt's query deadline matches its stage deadline.
            let first = stage(attempt, attempt, tenant.clone()).encode();
            let decoded = WireMessage::decode(&first).unwrap();
            assert!(
                decoded
                    .query_deadline()
                    .remaining_ms()
                    .is_some_and(|ms| ms <= 3_000)
            );
        }
    }

    #[test]
    fn decode_physical_plan_rejects_oob_scan_projection() {
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "t".into(),
                schema: Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                projection: Some(vec![3]),
                filters: vec![],
                key_sets: Vec::new(),
                limit: None,
            },
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        let mut reader = BufReader::new(&w.buf);
        let err = decode_physical_plan(&mut reader).unwrap_err();
        assert!(err.message.contains("Invalid TableScan projection index 3"));
    }

    #[test]
    fn hash_join_uses_one_tag_for_all_null_equality_modes() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::JoinType;
        use goose_ir::binary;
        use goose_ir::lit;

        let empty = || {
            Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: true,
                schema: Schema::empty(),
            })
        };
        for flags in [Vec::new(), vec![false], vec![true]] {
            let plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: empty(),
                right: empty(),
                join_type: JoinType::Inner,
                on: vec![(lit(3i64), lit(3i64))],
                filter: Some(Expr::Try(Box::new(binary(
                    lit(1i64),
                    BinaryOp::IsDistinctFrom,
                    lit(2i64),
                )))),
                schema: Schema::empty(),
                output_projection: None,
                null_equals_null: flags.clone(),
            };
            let mut w = BufWriter::new();
            encode_physical_plan(&mut w, &plan);
            let decoded = decode_physical_plan(&mut BufReader::new(&w.buf)).unwrap();
            let PhysicalPlan::HashJoin {
                null_equals_null,
                filter,
                ..
            } = decoded
            else {
                panic!("expected decoded HashJoin");
            };
            assert_eq!(null_equals_null, flags);
            assert!(
                matches!(filter, Some(Expr::Try(ref inner)) if matches!(inner.as_ref(),
                    Expr::BinaryExpr { op: BinaryOp::IsDistinctFrom, .. }
                ))
            );
            if !flags.is_empty() {
                let bad_plan = PhysicalPlan::HashJoin {
                    build_side: Default::default(),
                    left: empty(),
                    right: empty(),
                    join_type: JoinType::Inner,
                    on: vec![(lit(3i64), lit(3i64))],
                    filter: None,
                    schema: Schema::empty(),
                    output_projection: None,
                    null_equals_null: vec![true, false],
                };
                let mut bad_w = BufWriter::new();
                encode_physical_plan(&mut bad_w, &bad_plan);
                assert!(decode_physical_plan(&mut BufReader::new(&bad_w.buf)).is_err());
            }
        }
    }

    #[test]
    fn builtin_scalar_functions_roundtrip_with_stable_tags() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::lit;

        for (func, args, data_type) in [
            (ScalarFunc::Ascii, vec![lit("中")], DataType::Int32),
            (ScalarFunc::Chr, vec![lit(20013i64)], DataType::Utf8),
            (
                ScalarFunc::DateParse,
                vec![lit("2024-04-28"), lit("%Y-%m-%d")],
                DataType::TimestampMicros,
            ),
            (
                ScalarFunc::FromUnixtime,
                vec![lit(123i64)],
                DataType::TimestampMicros,
            ),
            (
                ScalarFunc::JsonExtractScalar,
                vec![lit(r#"{"a":42}"#), lit("$.a")],
                DataType::Utf8,
            ),
        ] {
            let expr = Expr::ScalarFunction {
                func,
                args,
                data_type,
            };
            let mut writer = BufWriter::new();
            encode_expr(&mut writer, &expr);
            let decoded = decode_expr(&mut BufReader::new(&writer.buf)).unwrap();
            assert_eq!(decoded, expr);
        }
    }

    #[test]
    fn moment_aggregates_roundtrip() {
        use goose_ir::AggFunc::*;
        for func in [SkewnessSamp, SkewnessPop, KurtosisSamp, KurtosisPop] {
            let expr = goose_ir::Expr::Aggregate {
                func,
                args: vec![goose_ir::lit(1i64)],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Float64,
            };
            let mut writer = BufWriter::new();
            encode_expr(&mut writer, &expr);
            assert_eq!(decode_expr(&mut BufReader::new(&writer.buf)).unwrap(), expr);
        }
    }

    #[test]
    fn asof_join_wire_preserves_match_direction_and_rejects_invalid_projection() {
        use goose_ir::AsofJoinType;
        use goose_ir::AsofMatchOp;
        use goose_ir::lit;

        let left = Field::new("left", DataType::Int64, false);
        let right = Field::new("right", DataType::Int64, false);
        let leaf = |field| {
            Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Schema::new(vec![field]),
            })
        };
        for op in [
            AsofMatchOp::GtEq,
            AsofMatchOp::Gt,
            AsofMatchOp::LtEq,
            AsofMatchOp::Lt,
        ] {
            for valid in [true, false] {
                let mut projected = right.clone();
                projected.nullable = true;
                let plan = PhysicalPlan::AsofJoin {
                    left: leaf(left.clone()),
                    right: leaf(right.clone()),
                    join_type: AsofJoinType::Left,
                    on: vec![(lit(0_i64), lit(0_i64))],
                    left_time: lit(17_i64),
                    right_time: lit(23_i64),
                    match_op: op,
                    schema: Schema::new(vec![projected]),
                    output_projection: Some((vec![], vec![usize::from(!valid)])),
                };
                let mut encoded = BufWriter::new();
                encode_physical_plan(&mut encoded, &plan);
                let decoded = decode_physical_plan(&mut BufReader::new(&encoded.buf));
                if valid {
                    let mut roundtrip = BufWriter::new();
                    encode_physical_plan(&mut roundtrip, &decoded.unwrap());
                    assert_eq!(roundtrip.buf, encoded.buf);
                } else {
                    assert_eq!(
                        decoded.unwrap_err().code,
                        goose_ir::ErrorCode::DataCorruption
                    );
                }
            }
        }
    }

    #[test]
    fn round_trips_pull_shuffle_and_data_lane_wire_messages() {
        use crate::distributed::partition_store::FetchChunkRequest;
        use crate::distributed::partition_store::FetchChunkResponse;
        use crate::distributed::partition_store::FetchStatus;

        let msgs = vec![
            WireMessage::OpenDataChannel,
            WireMessage::OpenDataChannelAck,
            WireMessage::FetchShuffleChunk {
                req: FetchChunkRequest {
                    job_id: 99,
                    exchange_id: 7,
                    attempt_id: 42,
                    partition_id: 3,
                    byte_offset: 128,
                    end_offset: 4096,
                    max_bytes: 65_536,
                    wait_ms: 10,
                    pipelined: true,
                },
            },
            WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::MoreData,
                    next_offset: 256,
                    chunks: vec![
                        ChunkPayload::from(vec![1, 2, 3]),
                        ChunkPayload::from(vec![4, 5]),
                    ],
                },
            },
        ];
        for msg in msgs {
            let decoded = WireMessage::decode(&msg.encode()).unwrap();
            assert_eq!(decoded.encode(), msg.encode());
        }
    }
}

mod profile_tests {
    use super::*;

    #[test]
    fn profile_identity_survives_the_wire() {
        use ProfileHashAggMode as A;
        use ProfileOperatorKind as K;
        let cases: &[K] = &[
            K::Scan {
                table_name: "t".into(),
            },
            K::Filter,
            K::Project,
            K::HashJoin,
            K::HashAgg(A::Single),
            K::HashAgg(A::Partial),
            K::HashAgg(A::Final),
            K::HashAgg(A::CascadingRollup),
            K::Distinct { partial: false },
            K::Distinct { partial: true },
            K::Sort,
            K::TopN,
            K::Limit,
            K::Window,
            K::Expand,
            K::Union,
            K::Intersect,
            K::Except,
            K::ExchangeSource {
                exchange_id: 0x123456789,
            },
            K::ShuffleExchange,
            K::RuntimeFilter,
            K::MaterializeCte { id: Some(7) },
            K::MaterializeCte { id: None },
            K::CteScan { id: Some(u64::MAX) },
            K::CteScan { id: None },
            K::Sink,
            K::Values,
            K::EmptyRelation,
            K::Other,
            K::Unnest,
            K::AsofJoin,
        ];
        for kind in cases {
            let incomplete = matches!(kind, K::Scan { .. });
            let node = ExecutionProfileNode {
                kind: kind.clone(),
                rf_meta: ProfileRuntimeFilterMeta {
                    join_id: 19,
                    elided_exact_rf: false,
                    applied_producer_join_ids: vec![3, 8],
                },
                operator: "presentation only".into(),
                metrics: goose_exec::metrics::MetricsSnapshot {
                    file_counts_incomplete: incomplete,
                    ..Default::default()
                },
                children: vec![],
            };
            let mut w = BufWriter::new();
            encode_profile_node(&mut w, &node);
            let mut measured = node.clone();
            measured.metrics.scan_timing.cpu_samples = 1;
            measured.metrics.scan_timing.sampled_cpu_ns = 15;
            let mut measured_wire = BufWriter::new();
            encode_profile_node(&mut measured_wire, &measured);
            assert_eq!(measured_wire.buf, w.buf);
            let read = decode_profile_node(&mut BufReader::new(&w.buf)).unwrap();
            assert!(!read.metrics.scan_timing.recorded());
            assert!(read.metrics.incomplete_local_cost);
            assert_eq!(read.metrics.file_counts_incomplete, incomplete);
            assert_eq!(read.kind, node.kind);
            assert_eq!(read.rf_meta, node.rf_meta);
            assert_eq!(read.operator, node.operator);
            let mut scheduled = node.clone();
            scheduled.metrics.output_schedule =
                Some(Box::new(goose_exec::metrics::OutputSchedule {
                    runs: 1,
                    finish_only_runs: 2,
                    ordered_runs: 3,
                    exchange_limited_runs: 4,
                    memory_limited_runs: 5,
                    requested: 6,
                    admitted: 7,
                    active: 8,
                    batches: 9,
                    finishes: 10,
                    wall_ns: 11,
                    finish_wall_ns: 12,
                    cpu_samples: 13,
                    cpu_ns: 14,
                    finish_cpu_ns: 15,
                }));
            let mut wire = BufWriter::new();
            encode_profile_node(&mut wire, &scheduled);
            let read = decode_profile_node(&mut BufReader::new(&wire.buf)).unwrap();
            assert_eq!(
                read.metrics.output_schedule,
                scheduled.metrics.output_schedule
            );
        }
    }
}

#[test]
fn topn_profile_counters_survive_the_wire() {
    use goose_exec::metrics::TopNCounters;

    let mut node = ExecutionProfileNode {
        kind: ProfileOperatorKind::Other,
        rf_meta: Default::default(),
        operator: "TopNExec".into(),
        metrics: Default::default(),
        children: vec![],
    };
    node.metrics.wall_time_ns = 99;
    node.metrics.topn = TopNCounters {
        ingest_ns: 1,
        merge_ns: 2,
        comparisons: 3,
        replacements: 4,
        payload_copies: 5,
        pruned_splits: u64::MAX,
    };
    let mut scan = node.clone();
    scan.operator = "MorselScanExec".into();
    scan.metrics.topn = TopNCounters::default();
    scan.metrics.spill_files = 7;
    node.children.push(scan);
    let mut w = BufWriter::new();
    encode_profile_node(&mut w, &node);
    let read = decode_profile_node(&mut BufReader::new(&w.buf)).unwrap();
    assert_eq!(read.metrics.topn, node.metrics.topn);
    assert_eq!(read.metrics.wall_time_ns, 99);
    assert_eq!(read.children[0].metrics.topn, TopNCounters::default());
    assert_eq!(read.children[0].metrics.spill_files, 7);
    assert!(read.metrics.topn.recorded());
}

#[test]
fn ordered_set_without_sort_key_is_rejected_before_execution() {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    for func in [AggFunc::Mode, AggFunc::PercentileDisc] {
        let mut args = vec![Expr::Literal(ScalarValue::Int64(10))];
        if func == AggFunc::PercentileDisc {
            args.push(Expr::Literal(ScalarValue::Float64(0.9)));
        }
        let expr = Expr::Aggregate {
            func,
            args,
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let mut writer = BufWriter::new();
        encode_expr(&mut writer, &expr);
        assert!(decode_expr(&mut BufReader::new(&writer.buf)).is_err());
    }
}

#[test]
fn exchange_membership_keeps_its_admitted_width_through_both_wire_hops() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    for last in [None, Some(810_i64), Some(i64::MAX)] {
        let mut key = KeyRange::default().with_words(vec![0; KeyRange::MAX_WORDS], false);
        if let Some(last) = last {
            for v in [-73, 0, last] {
                key.insert(v, None);
            }
        }
        let stats = vec![BucketStat {
            key_ranges: vec![(0, key.clone())],
            composite_key_blooms: Vec::new(),
            sort_samples: Vec::new(),
            bucket_id: 0,
            rows: 3,
            bytes: 24,
            digest: 0,
            has_null_key: false,
            output: None,
        }];
        let msg = WireMessage::StageResult {
            task_path: Some(goose_ir::task_path::Sample {
                phases: [7, 3, 2, 1],
                driver_tail_ns: 4,
                skew: Some(goose_ir::task_path::DriverSkew {
                    span_ns: 8,
                    last_driver: 3,
                }),
                worker_wall_ns: 30,
                breakdown: goose_ir::task_path::RestBreakdown {
                    rpc_overhead_ns: 0,
                    stage_setup_ns: 2,
                    scan_io_ns: 3,
                    pool_queue_wait_ns: 4,
                    os_off_cpu_ns: 1,
                    exchange_finish_ns: 3,
                    residual_ns: 0,
                },
                first_frame_ns: Some(9),
            }),
            progress: Default::default(),
            batches_bytes: vec![],
            profile: ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                operator: "source".into(),
                metrics: Default::default(),
                children: vec![],
            },
            peak_memory_bytes: 0,
            effective_memory_limit_bytes: Some(128 << 20),
            bucket_stats: stats,
            partition_table: None,
        };
        let encoded = msg.encode();
        if last != Some(i64::MAX) {
            assert!(encoded.len() < 1024);
        }
        let WireMessage::StageResult {
            mut bucket_stats,
            effective_memory_limit_bytes,
            task_path,
            ..
        } = WireMessage::decode(&encoded).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(
            task_path,
            Some(goose_ir::task_path::Sample {
                phases: [7, 3, 2, 1],
                driver_tail_ns: 4,
                skew: Some(goose_ir::task_path::DriverSkew {
                    span_ns: 8,
                    last_driver: 3
                }),
                worker_wall_ns: 30,
                breakdown: goose_ir::task_path::RestBreakdown {
                    rpc_overhead_ns: 0,
                    stage_setup_ns: 2,
                    scan_io_ns: 3,
                    pool_queue_wait_ns: 4,
                    os_off_cpu_ns: 1,
                    exchange_finish_ns: 3,
                    residual_ns: 0,
                },
                first_frame_ns: Some(9),
            })
        );
        assert_eq!(effective_memory_limit_bytes, Some(128 << 20));
        let (slot, range) = bucket_stats[0].key_ranges.pop().unwrap();
        assert_eq!(slot, 0);
        let Some(last) = last else {
            // An empty range never reserves its producer's ring on the receiving side.
            assert_eq!(range, key.with_words(Vec::new(), false));
            continue;
        };
        assert_eq!(range, key);
        let mut spec = TableScanSpec::new(
            "t",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        );
        spec.key_sets.extend(range.into_scan_set(0));
        let mut wire = BufWriter::new();
        encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec });
        let PhysicalPlan::Scan { spec } =
            decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap()
        else {
            unreachable!()
        };
        let rf = goose_vector::RuntimeFilter::from_exchange_keys(
            spec.schema.field(0),
            &spec.key_sets[0],
        );
        let keys = goose_vector::Vector::from_scalars(
            &DataType::Int64,
            &[-73, 0, last].map(ScalarValue::Int64),
        )
        .unwrap();
        assert_eq!(rf.eval_on_vector(&keys, None).active_count(), 3);
        assert_eq!(rf.is_exact(), last != i64::MAX);
    }
}

#[test]
fn worker_open_encodes_read_caps_only_when_configured() {
    for cap in [None, std::num::NonZeroU32::new(2)] {
        let limits = goose_vector::ReadLimits {
            max_inflight: cap,
            stores: cap
                .into_iter()
                .map(|n| ("s3://events".to_owned(), n))
                .collect(),
        };
        for scan_credit in [
            None,
            Some((
                "a".into(),
                ScanCreditEndpoint {
                    addr: "127.0.0.1:1".into(),
                    instance: 7,
                },
            )),
        ] {
            let message = WireMessage::OpenJob {
                profile_shuffle: false,
                job_id: 19,
                read_limits: limits.clone(),
                scan_credit,
            };
            let bytes = message.encode();
            assert_eq!(bytes[0], b'R');
            for unused_tag in [24, 63, 79, 80] {
                let mut unsupported = bytes.clone();
                unsupported[0] = unused_tag;
                assert!(WireMessage::decode(&unsupported).is_err());
            }
            let decoded = WireMessage::decode(&bytes).unwrap();
            assert_eq!(decoded.encode(), bytes);
            let WireMessage::OpenJob { read_limits, .. } = decoded else {
                panic!("expected an open job")
            };
            assert_eq!(read_limits, limits);
        }
    }
}

#[test]
fn key_range_max_words_scales_to_multi_million_keys_and_trims_exact_spans() {
    assert_eq!(KeyRange::MAX_WORDS, 1 << 24);
    assert_eq!(KeyRange::capacity(Some(146_000_000.0)), KeyRange::MAX_WORDS);
    for rows in [67_108_864.0, 1e12, f64::MAX] {
        assert_eq!(KeyRange::capacity(Some(rows)), KeyRange::MAX_WORDS);
    }
    // Small builds still allocate proportionally, not MAX_WORDS.
    assert!(KeyRange::capacity(Some(1_000.0)) < 1024);
    assert_eq!(
        KeyRange::capacity(Some(-1.0)),
        KeyRange::capacity(Some(0.0))
    );
    assert!((1..40).all(|e| KeyRange::capacity(Some((1u64 << e) as f64)).is_power_of_two()));

    // Exact span well below MAX_WORDS shrinks its backing vector when converted.
    let mut exact = KeyRange::default().with_words(vec![0; KeyRange::MAX_WORDS], false);
    for k in [1i64, 5_000, 12_000_000] {
        exact.insert(k, None);
    }
    let set = exact.into_scan_set(0).expect("exact key set survives");
    assert_eq!(set.base, 0);
    assert_eq!(set.max, 12_000_000);
    assert_eq!(set.words.len(), 187_501);
    assert_eq!(set.words.capacity(), set.words.len());
}

#[test]
fn claimed_collection_counts_reserve_at_most_the_remaining_payload() {
    let payload = [0u8; 1000];
    let reader = BufReader::new(&payload);
    assert_eq!(reader.initial_capacity::<u8>(1000), 1000);
    assert_eq!(reader.initial_capacity::<u64>(1000), 125);
    assert!(reader.initial_capacity::<PhysicalPlan>(1000) * size_of::<PhysicalPlan>() <= 1000);
    let large = vec![0u8; 1 << 20];
    assert_eq!(
        BufReader::new(&large).initial_capacity::<u8>(1 << 20),
        64 * 1024
    );

    // A union that claims one child per remaining byte fails on its first malformed child.
    let mut union = vec![11u8];
    union.extend_from_slice(&999u32.to_le_bytes());
    union.resize(1004, 0xFF);
    assert!(decode_physical_plan(&mut BufReader::new(&union)).is_err());

    // Forged FetchShuffleChunkReply chunk count exceeding remaining bytes is rejected.
    let mut forged = vec![93u8, 0];
    forged.extend_from_slice(&0u64.to_le_bytes());
    forged.extend_from_slice(&100u32.to_le_bytes());
    forged.resize(forged.len() + 100, 0);
    assert!(WireMessage::decode(&forged).is_err());
}

#[test]
fn empty_membership_range_ignores_a_forged_ring_capacity() {
    let msg = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(0, KeyRange::default().with_words(vec![0; 64], false))],
            composite_key_blooms: Vec::new(),
            sort_samples: Vec::new(),
            bucket_id: 0,
            rows: 0,
            bytes: 0,
            digest: 0,
            has_null_key: false,
            output: None,
        }],
        partition_table: None,
    };
    let mut encoded = msg.encode();
    // min, max, mask and a zero ring capacity: an empty range sends no words.
    let mut empty = Vec::new();
    empty.extend_from_slice(&i64::MAX.to_le_bytes());
    empty.extend_from_slice(&i64::MIN.to_le_bytes());
    empty.extend_from_slice(&0u64.to_le_bytes());
    let at = encoded
        .windows(empty.len() + 4)
        .position(|w| w[..empty.len()] == empty[..] && w[empty.len()..] == [0; 4])
        .expect("empty range encodes a zero capacity")
        + empty.len();
    // A forged capacity on an empty range must not reserve a ring on the receiver.
    encoded[at..at + 4].copy_from_slice(&(KeyRange::MAX_WORDS as u32).to_le_bytes());
    assert!(encoded.len() < 1024);
    let WireMessage::StageResult {
        mut bucket_stats, ..
    } = WireMessage::decode(&encoded).unwrap()
    else {
        unreachable!()
    };
    let (slot, range) = bucket_stats[0].key_ranges.pop().unwrap();
    assert_eq!(slot, 0);
    assert_eq!(range.mask, 0);
    assert_eq!(range.word_capacity(), 0);
}

#[test]
fn multi_key_exchange_filter_roundtrips_and_enforces_total_capacity() {
    let mut out = OutgoingExchange::for_targets(
        7,
        goose_ir::Partitioning::Hash(vec![goose_ir::col("a")], 4),
        vec!["127.0.0.1:9000".into()],
        4,
        None,
        goose_exec::ShuffleWireCompression::Auto,
    );
    out.filter_keys = vec![(0, 64), (2, 128), (5, 0)];
    let req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: Arc::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        }),
        stage_scans: vec![],
        outgoing: Some(Box::new(out.clone())),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        attempt: None,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        query_deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    let WireMessage::RunStage {
        outgoing: Some(decoded_out),
        ..
    } = WireMessage::decode(&req.encode()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(decoded_out.filter_keys, vec![(0, 64), (2, 128), (5, 0)]);
    assert_eq!(
        decoded_out.wire_compression,
        goose_exec::ShuffleWireCompression::Auto
    );

    for policy in [
        goose_exec::ShuffleWireCompression::Never,
        goose_exec::ShuffleWireCompression::Always,
        goose_exec::ShuffleWireCompression::Auto,
    ] {
        let mut p_out = out.clone();
        p_out.wire_compression = policy;
        let p_req = WireMessage::RunStage {
            job_id: 1,
            stage_id: 2,
            worker_id: 0,
            num_workers: 1,
            plan: Arc::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Default::default(),
            }),
            stage_scans: vec![],
            outgoing: Some(Box::new(p_out)),
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            stream_results: false,
            attempt: None,
            split_policy: None,
            memory_limit_bytes: None,
            deadline: Default::default(),
            query_deadline: Default::default(),
            max_scan_bytes: None,
            tenant: Default::default(),
        };
        let WireMessage::RunStage {
            outgoing: Some(decoded),
            ..
        } = WireMessage::decode(&p_req.encode()).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(decoded.wire_compression, policy);
    }

    // Duplicate slots or total capacity exceeding MAX_WORDS must be rejected on decode.
    let mut dup_out = out.clone();
    dup_out.filter_keys = vec![(1, 64), (1, 0)];
    let dup_req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: Arc::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        }),
        stage_scans: vec![],
        outgoing: Some(Box::new(dup_out)),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        attempt: None,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        query_deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    assert!(WireMessage::decode(&dup_req.encode()).is_err());

    let mut over_out = out;
    over_out.filter_keys = vec![
        (0, KeyRange::MAX_WORDS as u32),
        (1, KeyRange::MAX_WORDS as u32),
    ];
    let over_req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: Arc::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        }),
        stage_scans: vec![],
        outgoing: Some(Box::new(over_out)),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        attempt: None,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        query_deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    assert!(WireMessage::decode(&over_req.encode()).is_err());

    // BucketStat multi-key roundtrip (2 equality bitsets + 1 range-only key).
    let mut k0 = KeyRange::default().with_words(vec![0; 64], false);
    k0.insert(10, None);
    k0.insert(200, None);
    let mut k2 = KeyRange::default().with_words(vec![0; 64], false);
    k2.insert(2451180, None);
    k2.insert(2451544, None);
    let mut k5 = KeyRange::default();
    k5.insert(1, None);
    k5.insert(100, None);
    let resp = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(0, k0.clone()), (2, k2.clone()), (5, k5.clone())],
            composite_key_blooms: Vec::new(),
            sort_samples: Vec::new(),
            bucket_id: 0,
            rows: 2,
            bytes: 32,
            digest: 0,
            has_null_key: false,
            output: None,
        }],
        partition_table: None,
    };
    let WireMessage::StageResult { bucket_stats, .. } =
        WireMessage::decode(&resp.encode()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(
        bucket_stats[0].key_ranges,
        vec![(0, k0.clone()), (2, k2), (5, k5.clone())]
    );

    let wrap_stats = |bucket_stats: Vec<BucketStat>| WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats,
        partition_table: None,
    };

    // read_bucket_stats rejects > MAX_FILTER_KEYS entries.
    let too_many_ranges: Vec<_> = (0..=(KeyRange::MAX_FILTER_KEYS as u32))
        .map(|s| (s, k5.clone()))
        .collect();
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: too_many_ranges,
                composite_key_blooms: Vec::new(),
                sort_samples: Vec::new(),
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                has_null_key: false,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects duplicate slots.
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: vec![(0, k5.clone()), (0, k5.clone())],
                composite_key_blooms: Vec::new(),
                sort_samples: Vec::new(),
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                has_null_key: false,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects total non-empty ring capacity > MAX_WORDS.
    let mut big = KeyRange::default().with_words(vec![0; KeyRange::MAX_WORDS], false);
    big.insert(1, None);
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: vec![(0, big.clone()), (1, big)],
                composite_key_blooms: Vec::new(),
                sort_samples: Vec::new(),
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                has_null_key: false,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects non-empty key_ranges on more than one BucketStat.
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![
                BucketStat {
                    key_ranges: vec![(0, k0)],
                    composite_key_blooms: Vec::new(),
                    sort_samples: Vec::new(),
                    bucket_id: 0,
                    rows: 1,
                    bytes: 8,
                    digest: 0,
                    has_null_key: false,
                    output: None,
                },
                BucketStat {
                    key_ranges: vec![(1, k5)],
                    composite_key_blooms: Vec::new(),
                    sort_samples: Vec::new(),
                    bucket_id: 1,
                    rows: 1,
                    bytes: 8,
                    digest: 0,
                    has_null_key: false,
                    output: None,
                },
            ])
            .encode()
        )
        .is_err()
    );
}

#[test]
fn partial_window_decode_rejects_unordered_or_filtered_ranking() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    let input_schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let out_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let encode_and_decode = |order_by: Vec<SortExpr>, filter: Option<Box<goose_ir::Expr>>| {
        let plan = PhysicalPlan::Window {
            input: Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: input_schema.clone(),
            }),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: vec![],
                order_by,
                frame: None,
                filter,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            partition_limit: Some(5),
            partial: true,
            schema: out_schema.clone(),
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        decode_physical_plan(&mut BufReader::new(&w.buf))
    };

    // Valid ordered, unfiltered partial ranking Window roundtrips cleanly.
    let order = vec![SortExpr::new(goose_ir::col("x"), true, false)];
    assert!(encode_and_decode(order.clone(), None).is_ok());
    // Empty order_by must be rejected on decode.
    assert!(encode_and_decode(vec![], None).is_err());
    // Filtered ranking Window must be rejected on decode.
    assert!(encode_and_decode(order, Some(Box::new(goose_ir::lit(true)))).is_err());
}

#[test]
fn pruned_partial_rollup_roundtrips_and_rejects_invalid_specs() {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    use crate::operators::hash_agg::HashAggMode;
    use crate::operators::hash_agg::RollupPruneSpec;

    let base_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]);
    let expand_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let final_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let expand = PhysicalPlan::Expand {
        input: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: base_schema,
        }),
        projections: vec![
            vec![
                goose_ir::col("k0"),
                goose_ir::col("k1"),
                goose_ir::lit(0i64),
                goose_ir::col("v"),
            ],
            vec![
                goose_ir::col("k0"),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(1i64),
                goose_ir::col("v"),
            ],
            vec![
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(2i64),
                goose_ir::col("v"),
            ],
        ],
        schema: expand_schema.clone(),
    };
    let valid_win = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![goose_ir::col("k0")],
        order_by: vec![SortExpr::new(goose_ir::col("total"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let agg_expr = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let roundtrip = |spec: RollupPruneSpec, default_groups: Vec<Vec<ScalarValue>>| {
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(expand.clone()),
            group_exprs: vec![
                goose_ir::col("k0"),
                goose_ir::col("k1"),
                goose_ir::col("gid"),
            ],
            aggr_exprs: vec![agg_expr.clone()],
            mode: HashAggMode::RollupPrunedPartial(Box::new(spec)),
            default_groups,
            default_key_positions: vec![],
            schema: expand_schema.clone(),
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        decode_physical_plan(&mut BufReader::new(&w.buf))
    };

    let valid_spec = RollupPruneSpec {
        final_schema: final_schema.clone(),
        complete_levels: 2,
        window_exprs: vec![valid_win.clone()],
        partition_limit: 5,
    };
    assert!(roundtrip(valid_spec.clone(), vec![]).is_ok());

    // complete_levels == 0 or >= projections.len() rejected.
    let mut bad = valid_spec.clone();
    bad.complete_levels = 0;
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.complete_levels = 3;
    assert!(roundtrip(bad, vec![]).is_err());

    // partition_limit == 0 rejected.
    let mut bad = valid_spec.clone();
    bad.partition_limit = 0;
    assert!(roundtrip(bad, vec![]).is_err());

    // Unordered or filtered window rejected.
    let mut bad = valid_spec.clone();
    bad.window_exprs[0].order_by.clear();
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.window_exprs[0].filter = Some(Box::new(goose_ir::lit(true)));
    assert!(roundtrip(bad, vec![]).is_err());

    // final_schema length or key type mismatch rejected.
    let mut bad = valid_spec.clone();
    bad.final_schema = Schema::new(final_schema.fields[..3].to_vec());
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.final_schema.fields[0].data_type = DataType::Utf8;
    assert!(roundtrip(bad, vec![]).is_err());

    // Partial pruned rollup cannot synthesize default groups.
    assert!(
        roundtrip(
            valid_spec,
            vec![vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(2),
            ]]
        )
        .is_err()
    );
}

#[test]
fn dense_bloom_admission_tracks_rejected_probes_and_preserves_members() {
    // About 1.45 bits/key. Most bits are set, yet many misses still
    // fail at least one of the three probes.
    const N: u64 = 45_000;
    let mut words = vec![0; 1024];
    let hash = |i| goose_ir::hash::hash_u64(i * 31);
    for i in 0..N {
        goose_vector::BloomFilter::insert_block_hash(&mut words, hash(i));
    }
    let ones: u32 = words.iter().map(|w| w.count_ones()).sum();
    assert!(ones > 48 * 1024);
    let range = |words| KeyRange::from_shared(0, (N * 31) as i64, u64::MAX, words, None);
    let set = range(words).into_scan_set(0).unwrap();
    let bloom = goose_vector::BloomFilter::from_blocks(set.words);
    assert!((0..N).all(|i| bloom.might_contain_hash(hash(i))));
    let misses = (N..2 * N)
        .filter(|&i| !bloom.might_contain_hash(hash(i)))
        .count();
    assert!(misses > N as usize / 4, "{misses}");
    // Same average density can be useless when whole blocks are full.
    let mut skewed = vec![u64::MAX; 1024];
    skewed[900..].fill(0);
    assert!(range(skewed).into_scan_set(0).is_none());
    assert!(range(vec![u64::MAX; 1024]).into_scan_set(0).is_none());
}

#[test]
fn key_range_keeps_tens_of_millions_of_keys_below_bloom_saturation() {
    // 32M distinct keys saturated the former 1M-word ring past the 75% cutoff.
    const KEYS: i64 = 32_000_000;
    let words = KeyRange::capacity(Some(KEYS as f64));
    assert_eq!(words, 1 << 23);
    let shared: Vec<std::sync::atomic::AtomicU64> = (0..words)
        .map(|_| std::sync::atomic::AtomicU64::new(0))
        .collect();
    let key = |i: i64| i.wrapping_mul(7_919) + 1;
    (0..KEYS).for_each(|i| KeyRange::insert_shared(&shared, key(i)));
    let words: Vec<u64> = shared
        .into_iter()
        .map(std::sync::atomic::AtomicU64::into_inner)
        .collect();
    let ones: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
    assert!(ones * 2 < words.len() as u64 * 64, "{ones} bits set");
    let range = KeyRange::from_shared(key(0), key(KEYS - 1), u64::MAX, words, None);
    let set = range
        .into_scan_set(0)
        .expect("an unsaturated Bloom survives");
    assert!(set.is_bloom);
    assert_eq!(set.words.len(), 1 << 23);
    let bloom = goose_vector::BloomFilter::from_blocks(set.words);
    assert!(
        (0..KEYS)
            .step_by(997)
            .all(|i| bloom.might_contain_hash(goose_ir::hash::hash_u64(key(i) as u64)))
    );
}

#[test]
fn explicit_bloom_memberships_round_trip_untruncated_with_several_scan_sets() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    // A small observed span inside a large shared Bloom ring.
    let keys: Vec<i64> = (1_000..1_400).step_by(7).collect();
    let mut bloom = KeyRange::default().with_words(vec![0; 1 << 15], true);
    let mut exact = KeyRange::default().with_words(vec![0; 64], false);
    for &k in &keys {
        bloom.insert(k, None);
        exact.insert(k * 2, None);
    }
    assert!(!exact.is_bloom());
    let msg = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(0, bloom.clone()), (1, exact.clone())],
            composite_key_blooms: Vec::new(),
            sort_samples: Vec::new(),
            bucket_id: 0,
            rows: keys.len() as u64,
            bytes: 8,
            digest: 0,
            has_null_key: false,
            output: None,
        }],
        partition_table: None,
    };
    let WireMessage::StageResult {
        mut bucket_stats, ..
    } = WireMessage::decode(&msg.encode()).unwrap()
    else {
        unreachable!()
    };
    let ranges = std::mem::take(&mut bucket_stats[0].key_ranges);
    assert_eq!(ranges, vec![(0, bloom), (1, exact)]);
    let mut spec = TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int32, true),
        ]),
    );
    for (slot, range) in ranges {
        spec.key_sets.extend(range.into_scan_set(slot as usize));
    }
    assert_eq!(spec.key_sets.len(), 2);
    assert!(spec.key_sets[0].is_bloom);
    assert_eq!(spec.key_sets[0].words.len(), 1 << 15);
    assert!(!spec.key_sets[1].is_bloom);
    let mut wire = BufWriter::new();
    encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec: spec.clone() });
    let PhysicalPlan::Scan { spec: decoded } =
        decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(decoded, spec);
    for (set, ty, scale) in [
        (&decoded.key_sets[0], DataType::Int64, 1),
        (&decoded.key_sets[1], DataType::Int32, 2),
    ] {
        let rf =
            goose_vector::RuntimeFilter::from_exchange_keys(decoded.schema.field(set.slot), set);
        assert_eq!(rf.is_exact(), !set.is_bloom);
        let values: Vec<_> = keys
            .iter()
            .map(|&k| match ty {
                DataType::Int32 => ScalarValue::Int32((k * scale) as i32),
                _ => ScalarValue::Int64(k * scale),
            })
            .collect();
        let vector = goose_vector::Vector::from_scalars(&ty, &values).unwrap();
        assert_eq!(rf.eval_on_vector(&vector, None).active_count(), keys.len());
    }
}

#[test]
fn scan_memberships_reject_excess_count_total_words_and_bad_bloom_rings() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScanKeySet;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    let width = KeyRange::MAX_FILTER_KEYS + 1;
    let schema = Schema::new(
        (0..width)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect(),
    );
    let set = |slot, is_bloom, words: usize| ScanKeySet {
        slot,
        base: 0,
        max: 64 * words as i64 - 1,
        is_bloom,
        words: std::sync::Arc::new(vec![1; words]),
    };
    let roundtrip = |key_sets: Vec<ScanKeySet>| {
        let mut spec = TableScanSpec::new("t", schema.clone());
        spec.key_sets = key_sets;
        let mut wire = BufWriter::new();
        encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec });
        decode_physical_plan(&mut BufReader::new(&wire.buf))
    };
    assert!(roundtrip((0..width - 1).map(|i| set(i, false, 2)).collect()).is_ok());
    assert!(roundtrip((0..width).map(|i| set(i, false, 2)).collect()).is_err());
    assert!(roundtrip(vec![set(0, false, 2), set(0, false, 2)]).is_err());
    // A Bloom ring is any non-empty power of two, independent of its span.
    let mut small_span = set(0, true, 1 << 10);
    small_span.max = 200;
    assert!(roundtrip(vec![small_span.clone()]).is_ok());
    small_span.words = std::sync::Arc::new(vec![1; 3 << 8]);
    assert!(roundtrip(vec![small_span]).is_err());
    let half = KeyRange::MAX_WORDS / 2;
    assert!(roundtrip(vec![set(0, true, half), set(1, true, half)]).is_ok());
    assert!(
        roundtrip(vec![
            set(0, true, half),
            set(1, true, half),
            set(2, true, 1)
        ])
        .is_err()
    );
}

#[test]
fn coalesce_shuffle_segments_and_mixed_incoming_exchanges_roundtrip() {
    let coalesce = WireMessage::CoalesceShuffleSegments {
        job_id: 99,
        exchange_id: 7,
        output_attempt: 500,
        output_fragment: 2,
        num_buckets: 64,
        bucket_owners: (0..64).map(|b| b / 4).collect(),
        input_runs: vec![
            ChunkRun {
                attempt: 101,
                fragment: 0,
                bucket: 3,
                count: 5,
            },
            ChunkRun {
                attempt: 102,
                fragment: 1,
                bucket: 3,
                count: 4,
            },
        ],
        object_store: ObjectStoreShuffleSpec {
            shuffle_uri: "file:///tmp/shuffle-test".into(),
            credentials: vec![],
        },
        memory_limit_bytes: Some(128 << 20),
        deadline: Default::default(),
    };
    let WireMessage::CoalesceShuffleSegments {
        job_id,
        exchange_id,
        output_attempt,
        output_fragment,
        num_buckets,
        bucket_owners,
        input_runs,
        object_store,
        memory_limit_bytes,
        ..
    } = WireMessage::decode(&coalesce.encode()).unwrap()
    else {
        panic!("expected CoalesceShuffleSegments");
    };
    assert_eq!(job_id, 99);
    assert_eq!(exchange_id, 7);
    assert_eq!(output_attempt, 500);
    assert_eq!(output_fragment, 2);
    assert_eq!(num_buckets, 64);
    assert_eq!(bucket_owners.len(), 64);
    assert_eq!(input_runs.len(), 2);
    assert_eq!(object_store.shuffle_uri, "file:///tmp/shuffle-test");
    assert_eq!(memory_limit_bytes, Some(128 << 20));

    let result = WireMessage::CoalescedShuffleResult {
        runs: vec![ChunkRun {
            attempt: 500,
            fragment: 2,
            bucket: 3,
            count: 9,
        }],
    };
    let WireMessage::CoalescedShuffleResult { runs } =
        WireMessage::decode(&result.encode()).unwrap()
    else {
        panic!("expected CoalescedShuffleResult");
    };
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].count, 9);

    let mixed = WireMessage::RunStage {
        job_id: 99,
        stage_id: 3,
        worker_id: 1,
        num_workers: 4,
        plan: Arc::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        }),
        stage_scans: vec![],
        outgoing: None,
        incoming_shuffle: Some(ObjectStoreShuffleSpec {
            shuffle_uri: "file:///tmp/shuffle-test".into(),
            credentials: vec![],
        }),
        incoming_object_store_exchanges: vec![7, 11],
        incoming_exchanges: vec![],
        stream_results: false,
        attempt: None,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        query_deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    let WireMessage::RunStage {
        incoming_object_store_exchanges,
        ..
    } = WireMessage::decode(&mixed.encode()).unwrap()
    else {
        panic!("expected RunStage");
    };
    assert_eq!(incoming_object_store_exchanges, vec![7, 11]);
}

#[test]
fn numeric_range_window_roundtrip() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::RangeOffset;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFrame;
    use goose_ir::WindowFrameBound;
    use goose_ir::WindowFrameUnits;
    use goose_ir::WindowFunc;

    let input_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let expr = WindowExpr {
        func: WindowFunc::Count,
        args: vec![],
        partition_by: vec![],
        order_by: vec![SortExpr::new(goose_ir::col("k"), false, true)],
        frame: Some(WindowFrame {
            units: WindowFrameUnits::Range,
            start: WindowFrameBound::RangePreceding(RangeOffset::Exact(125, 2)),
            end: WindowFrameBound::RangeFollowing(
                RangeOffset::new(&ScalarValue::Float64(0.5)).unwrap(),
            ),
        }),
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let plan = PhysicalPlan::Window {
        input: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: input_schema,
        }),
        window_exprs: vec![expr.clone()],
        partition_limit: None,
        partial: false,
        schema: out_schema,
    };
    let mut writer = BufWriter::new();
    encode_physical_plan(&mut writer, &plan);
    let PhysicalPlan::Window { window_exprs, .. } =
        decode_physical_plan(&mut BufReader::new(&writer.buf)).unwrap()
    else {
        panic!("expected Window");
    };
    assert_eq!(window_exprs, vec![expr]);
}

#[test]
fn scan_credit_grant_and_static_progress_roundtrip() {
    let credit = WireMessage::ScanCreditGranted { granted_bytes: 1 };
    let encoded = credit.encode();
    let decoded = WireMessage::decode(&encoded).unwrap();
    assert!(matches!(
        decoded,
        WireMessage::ScanCreditGranted { granted_bytes: 1 }
    ));
    assert_eq!(decoded.encode(), encoded);

    let sample = goose_vector::WorkerScanSnapshot {
        cpu: Some((123_456_789, 8)),
        counters: [10, 20, 30, 40, 50],
        shards: Vec::new(),
        mem_bytes: 64 << 20,
        live_disk_bytes: 12 << 20,
        s3_bytes_read: 99 << 20,
        prefetch_bytes: 8 << 20,
    };
    let encoded = WireMessage::StaticProgress {
        sample: sample.clone(),
    }
    .encode();
    let WireMessage::StaticProgress { sample: decoded } = WireMessage::decode(&encoded).unwrap()
    else {
        panic!("expected StaticProgress");
    };
    assert_eq!(decoded.cpu, sample.cpu);
    assert_eq!(decoded.counters, sample.counters);
    assert_eq!(decoded.mem_bytes, sample.mem_bytes);
    assert_eq!(decoded.live_disk_bytes, sample.live_disk_bytes);
    assert_eq!(decoded.s3_bytes_read, sample.s3_bytes_read);
    assert_eq!(decoded.prefetch_bytes, sample.prefetch_bytes);
}

#[test]
fn deep_expr_and_plan_respect_wire_depth_limit() {
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;

    let mut ok_expr = Expr::Literal(ScalarValue::Int64(1));
    for _ in 0..40 {
        ok_expr = Expr::Cast {
            expr: Box::new(ok_expr),
            data_type: DataType::Int64,
        };
    }
    let mut w = BufWriter::new();
    encode_expr(&mut w, &ok_expr);
    assert_eq!(decode_expr(&mut BufReader::new(&w.buf)).unwrap(), ok_expr);

    let mut deep_expr = Expr::Literal(ScalarValue::Int64(1));
    for _ in 0..100 {
        deep_expr = Expr::Cast {
            expr: Box::new(deep_expr),
            data_type: DataType::Int64,
        };
    }
    let mut deep_w = BufWriter::new();
    encode_expr(&mut deep_w, &deep_expr);
    assert_eq!(
        decode_expr(&mut BufReader::new(&deep_w.buf))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
}

#[test]
fn membership_facts_and_null_key_bucket_stat_round_trip_and_validate() {
    use goose_exec::distributed::protocol::IncomingExchangeSpec;
    use goose_exec::distributed::protocol::OutgoingExchange;
    use goose_ir::Partitioning;
    use goose_ir::Schema;

    use crate::operators::subquery_join::MembershipFacts;

    for facts in [
        MembershipFacts {
            right_is_empty: true,
            right_has_null: false,
        },
        MembershipFacts {
            right_is_empty: false,
            right_has_null: true,
        },
        MembershipFacts {
            right_is_empty: false,
            right_has_null: false,
        },
    ] {
        let mut out = OutgoingExchange::for_targets(
            7,
            Partitioning::Hash(vec![], 4),
            vec!["127.0.0.1:1".into()],
            4,
            None,
            goose_exec::ShuffleWireCompression::Auto,
        );
        out.track_null_key = true;
        let msg = WireMessage::RunStage {
            stream_results: false,
            attempt: None,
            job_id: 1,
            stage_id: 2,
            worker_id: 0,
            num_workers: 4,
            plan: Arc::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Schema::empty(),
            }),
            stage_scans: vec![],
            outgoing: Some(Box::new(out)),
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![IncomingExchangeSpec {
                exchange_id: 9,
                total_buckets: 4,
                is_broadcast: false,
                assigned_buckets: vec![0],
                skew_slices: vec![],
                committed: vec![],
                producer_addrs: vec![],
                pull_directory: None,
                pipelined: false,
                membership_facts: Some(facts),
            }],
            split_policy: None,
            memory_limit_bytes: None,
            deadline: goose_vector::QueryDeadline::after_ms(None),
            query_deadline: goose_vector::QueryDeadline::after_ms(None),
            tenant: goose_ir::TenantTag::current(),
            max_scan_bytes: None,
        };
        let WireMessage::RunStage {
            outgoing,
            incoming_exchanges,
            ..
        } = WireMessage::decode(&msg.encode()).unwrap()
        else {
            unreachable!()
        };
        assert!(outgoing.unwrap().track_null_key);
        assert_eq!(incoming_exchanges[0].membership_facts, Some(facts));
    }

    // Empty build cannot also report a NULL key.
    let bad_run = WireMessage::RunStage {
        stream_results: false,
        attempt: None,
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 4,
        plan: Arc::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::empty(),
        }),
        stage_scans: vec![],
        outgoing: None,
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![IncomingExchangeSpec {
            exchange_id: 9,
            total_buckets: 4,
            is_broadcast: false,
            assigned_buckets: vec![0],
            skew_slices: vec![],
            committed: vec![],
            producer_addrs: vec![],
            pull_directory: None,
            pipelined: false,
            membership_facts: Some(MembershipFacts {
                right_is_empty: true,
                right_has_null: true,
            }),
        }],
        split_policy: None,
        memory_limit_bytes: None,
        deadline: goose_vector::QueryDeadline::after_ms(None),
        query_deadline: goose_vector::QueryDeadline::after_ms(None),
        tenant: goose_ir::TenantTag::current(),
        max_scan_bytes: None,
    };
    assert_eq!(
        WireMessage::decode(&bad_run.encode()).unwrap_err().code,
        goose_ir::ErrorCode::DataCorruption
    );

    // Empty bucket cannot report has_null_key = true.
    let bad_result = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: goose_exec::ExecutionProfileNode {
            kind: goose_exec::ProfileOperatorKind::Other,
            operator: "Empty".into(),
            rf_meta: Default::default(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![],
            composite_key_blooms: Vec::new(),
            sort_samples: Vec::new(),
            bucket_id: 0,
            rows: 0,
            bytes: 0,
            digest: 0,
            has_null_key: true,
            output: None,
        }],
        partition_table: None,
    };
    assert_eq!(
        WireMessage::decode(&bad_result.encode()).unwrap_err().code,
        goose_ir::ErrorCode::DataCorruption
    );
}

#[test]
fn typed_key_range_and_composite_bloom_wire_roundtrip_and_compaction() {
    use goose_exec::config::StageScanBloom;
    use goose_exec::config::WorkLeaseSpec;
    use goose_exec::config::WorkLeaseUnitKind;
    use goose_exec::distributed::runtime_filter_codec::compact_key_range_for_wire;
    use goose_ir::ScalarValue;
    use goose_ir::hash::hash_bytes;

    // 1. Typed KeyRange across Utf8, Binary, UInt64, Decimal128, Int16.
    let cases: Vec<(Vec<ScalarValue>, usize)> = vec![
        (
            vec![
                ScalarValue::Utf8("banana".into()),
                ScalarValue::Utf8("apple".into()),
                ScalarValue::Utf8("cherry".into()),
            ],
            8,
        ),
        (
            vec![
                ScalarValue::Binary(vec![0x02, 0x10]),
                ScalarValue::Binary(vec![0x01, 0xFF]),
                ScalarValue::Binary(vec![0x03, 0x00]),
            ],
            8,
        ),
        (
            vec![
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(42),
                ScalarValue::UInt64(1_000_000),
            ],
            8,
        ),
        (
            vec![
                ScalarValue::Decimal128(12_345, 18, 2),
                ScalarValue::Decimal128(-5_000, 18, 2),
                ScalarValue::Decimal128(99_999, 18, 2),
            ],
            8,
        ),
        (
            vec![
                ScalarValue::Int16(-100),
                ScalarValue::Int16(0),
                ScalarValue::Int16(250),
            ],
            8,
        ),
    ];

    for (vals, words) in cases {
        let mut r1 = KeyRange::with_words(vec![0u64; words], true);
        let mut r2 = KeyRange::with_words(vec![0u64; words], true);
        for (i, v) in vals.iter().enumerate() {
            let h = hash_bytes(format!("{v:?}").as_bytes());
            if i % 2 == 0 {
                r1.insert_typed_scalar(v.clone(), h);
            } else {
                r2.insert_typed_scalar(v.clone(), h);
            }
        }
        r1.merge(r2, None);
        assert!(r1.is_bloom());
        let expected_lo = vals
            .iter()
            .min_by(|a, b| a.sql_partial_cmp(b).unwrap())
            .unwrap()
            .clone();
        let expected_hi = vals
            .iter()
            .max_by(|a, b| a.sql_partial_cmp(b).unwrap())
            .unwrap()
            .clone();
        assert_eq!(
            r1.typed_bounds(),
            Some(&(expected_lo.clone(), expected_hi.clone()))
        );

        let msg = WireMessage::StageResult {
            task_path: None,
            progress: Default::default(),
            batches_bytes: vec![],
            profile: goose_exec::ExecutionProfileNode {
                kind: goose_exec::ProfileOperatorKind::Other,
                operator: "TypedRF".into(),
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: vec![],
            },
            peak_memory_bytes: 0,
            effective_memory_limit_bytes: None,
            bucket_stats: vec![BucketStat {
                bucket_id: 0,
                rows: vals.len() as u64,
                bytes: 128,
                digest: 1,
                has_null_key: false,
                key_ranges: vec![(0, r1.clone())],
                composite_key_blooms: vec![(vec![0, 1], r1.clone())],
                sort_samples: Vec::new(),
                output: None,
            }],
            partition_table: None,
        };
        let WireMessage::StageResult { bucket_stats, .. } =
            WireMessage::decode(&msg.encode()).unwrap()
        else {
            panic!("expected StageResult");
        };
        assert_eq!(
            bucket_stats[0].key_ranges[0].1.typed_bounds(),
            Some(&(expected_lo.clone(), expected_hi.clone()))
        );
        assert_eq!(bucket_stats[0].key_ranges[0].1.words(), r1.words());
        assert_eq!(bucket_stats[0].composite_key_blooms[0].0, vec![0, 1]);
        assert_eq!(
            bucket_stats[0].composite_key_blooms[0].1.words(),
            r1.words()
        );

        // Compaction folds Bloom words while preserving typed bounds.
        let compacted = compact_key_range_for_wire(&r1, 32);
        assert!(compacted.words().len() <= 4);
        assert_eq!(compacted.typed_bounds(), Some(&(expected_lo, expected_hi)));
    }

    // 2. StageSplitPolicy validation rejects invalid work_lease / extended_scan_blooms.
    let bad_policy = StageSplitPolicy {
        replay_off_owner: false,
        base_morsel_size: 1024,
        target_morsel_bytes: 0,
        target_drivers: 2,
        worker_ring: std::sync::Arc::from([1u64]),
        all_loopback: true,
        work_lease: Some(WorkLeaseSpec {
            server_addr: "127.0.0.1:9999".into(),
            job_id: 1,
            stage_id: 1,
            unit_kind: WorkLeaseUnitKind::Morsels,
            initial_units: vec![5],
            total_units: 4, // out of bounds
            is_static: false,
        }),
        extended_scan_blooms: Vec::new(),
        result_page_inline_threshold_bytes: None,
    };
    let mut bad_msg = WireMessage::RunStage {
        job_id: 1,
        stage_id: 1,
        worker_id: 0,
        num_workers: 1,
        plan: Arc::new(goose_exec::PhysicalPlan::Values {
            schema: goose_ir::Schema::empty(),
            rows: vec![],
        }),
        stage_scans: vec![],
        outgoing: None,
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        split_policy: Some(bad_policy),
        memory_limit_bytes: None,
        deadline: goose_vector::QueryDeadline::after_ms(None),
        query_deadline: goose_vector::QueryDeadline::after_ms(None),
        tenant: goose_ir::TenantTag::current(),
        max_scan_bytes: None,
        stream_results: false,
        attempt: None,
    };
    assert_eq!(
        WireMessage::decode(&bad_msg.encode()).unwrap_err().code,
        goose_ir::ErrorCode::DataCorruption
    );

    if let WireMessage::RunStage { split_policy, .. } = &mut bad_msg {
        let p = split_policy.as_mut().unwrap();
        p.work_lease = None;
        p.extended_scan_blooms.push(StageScanBloom {
            table_name: "t".into(),
            col_slots: vec![0, 1],
            utf8_bounds: None,
            is_empty: false,
            words: std::sync::Arc::new(vec![1, 2, 3]), // not power of two
        });
    }
    assert_eq!(
        WireMessage::decode(&bad_msg.encode()).unwrap_err().code,
        goose_ir::ErrorCode::DataCorruption
    );

    // 3. Oversized (>1024B) variable-width build sets `typed_bounds_dropped` which must survive
    //    wire roundtrip so Bloom words are preserved instead of falling into the integer path.
    let mut dropped = KeyRange::with_words(vec![0u64; 8], true);
    let long_str = "x".repeat(2048);
    dropped.insert_typed_scalar(
        ScalarValue::Utf8(long_str.clone()),
        hash_bytes(long_str.as_bytes()),
    );
    assert!(dropped.typed_bounds().is_none());
    let mut bw = goose_exec::distributed::protocol::BufWriter::new();
    goose_exec::distributed::runtime_filter_codec::encode_bounded_key_range(
        &dropped, 4096, &mut bw,
    );
    let mut br = goose_exec::distributed::protocol::BufReader::new(&bw.buf);
    let (decoded, _res) = goose_exec::distributed::runtime_filter_codec::decode_bounded_key_range(
        &mut br, 4096, None,
    )
    .unwrap();
    assert!(decoded.typed_bounds().is_none());
    assert!(decoded.is_bloom());
    assert_eq!(decoded.words(), dropped.words());
    let domain = crate::distributed::cluster::join_filter::ScanDomain::from(decoded);
    assert!(
        domain.bloom_words.is_some(),
        "oversized Utf8 build must retain Bloom words across wire roundtrip"
    );
}

#[test]
fn saturated_typed_bloom_falls_back_to_complete_bounds_on_wire() {
    use goose_exec::distributed::runtime_filter_codec::decode_bounded_key_range;
    use goose_exec::distributed::runtime_filter_codec::encode_bounded_key_range;
    use goose_ir::ScalarValue;
    use goose_ir::hash::hash_bytes;

    let mut range = KeyRange::with_words(vec![0; 64], true);
    range.insert_typed_scalar(ScalarValue::Null(goose_ir::DataType::Utf8), 0);
    assert_eq!(range.mask, 0);
    for i in 0..10_000 {
        let key = format!("租户-{i:04}");
        let hash = hash_bytes(key.as_bytes());
        range.insert_typed_scalar(ScalarValue::Utf8(key), hash);
    }
    let mut w = BufWriter::new();
    encode_bounded_key_range(&range, 1024, &mut w);
    assert!(w.buf.len() < 100);
    let (mut decoded, _) =
        decode_bounded_key_range(&mut BufReader::new(&w.buf), 512, None).unwrap();
    assert_eq!(decoded.typed_bounds(), range.typed_bounds());
    assert!(decoded.words().is_empty());
    // A second worker cannot supply the missing membership for the first.
    let mut sparse = KeyRange::with_words(vec![0; 64], true);
    sparse.insert_typed_scalar(ScalarValue::Utf8(String::new()), hash_bytes(b""));
    // Include header and bounds when folding a non-saturated filter.
    let mut small = BufWriter::new();
    encode_bounded_key_range(&sparse, 64, &mut small);
    assert!(small.buf.len() <= 64);
    let (folded, _) = decode_bounded_key_range(&mut BufReader::new(&small.buf), 64, None).unwrap();
    assert_eq!(folded.typed_bounds(), sparse.typed_bounds());
    assert!(!folded.words().is_empty());
    decoded.merge(sparse, None);
    assert!(decoded.words().is_empty());
    assert_eq!(
        decoded.typed_bounds().unwrap().0,
        ScalarValue::Utf8(String::new())
    );
    w.buf.pop();
    assert!(decode_bounded_key_range(&mut BufReader::new(&w.buf), 512, None).is_err());
}

#[test]
fn wire_messages_and_credentials_redact_secrets_in_debug() {
    use goose_exec::ExecutionConfig;
    use goose_exec::distributed::protocol::EncodedStageScan;
    use goose_exec::distributed::protocol::ObjectStoreShuffleSpec;
    use goose_exec::distributed::transport::RpcAuthToken;
    use goose_vector::WireGrantEntry;

    let access_id = "AKIA_TEST_ACCESS_KEY_ID_001";
    let secret_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCY_SECRET_KEY";
    let session_tok = "IQoJb3JpZ2luX2VjEP___SECRET_SESSION_TOKEN";
    let rpc_secret = "cluster-rpc-shared-secret-token-xyz";
    let uri_secret = "shuffle-userinfo-pass-secret";
    let compact_secret = "compaction-inline-storage-secret";

    let scan_grant = WireGrantEntry::new(
        "s3://lake-bucket/sales/orders",
        vec![
            ("s3.access-key-id".into(), access_id.into()),
            ("s3.secret-access-key".into(), secret_key.into()),
            ("s3.session-token".into(), session_tok.into()),
        ],
        Some(1_950_000_000_000),
    );
    let shuffle_spec = ObjectStoreShuffleSpec {
        shuffle_uri: format!("https://svc:{uri_secret}@s3.example.com/shuffle?token={session_tok}"),
        credentials: vec![WireGrantEntry::new(
            "s3://shuffle-bucket/run-1",
            vec![("s3.secret-access-key".into(), secret_key.into())],
            None,
        )],
    };
    let encoded_scan = EncodedStageScan {
        table_name: "orders".into(),
        schema: goose_ir::Schema::empty(),
        kind_tag: goose_vector::STAGE_SOURCE_KIND_IO,
        payload: Arc::from(&b"raw-stage-descriptor"[..]),
        credentials: vec![scan_grant.clone()],
    };
    let plan = Arc::new(PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: goose_ir::Schema::empty(),
    });
    let run_stage = WireMessage::RunStage {
        stream_results: false,
        job_id: 7,
        stage_id: 1,
        worker_id: 0,
        num_workers: 2,
        plan: Arc::clone(&plan),
        stage_scans: vec![encoded_scan.clone()],
        outgoing: Some(Box::new(OutgoingExchange::for_targets(
            1,
            goose_ir::Partitioning::Single,
            vec!["127.0.0.1:9001".into()],
            1,
            Some(shuffle_spec.clone()),
            goose_exec::ShuffleWireCompression::Auto,
        ))),
        incoming_shuffle: Some(shuffle_spec.clone()),
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        query_deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
        attempt: Some(1),
    };
    let run_sink = WireMessage::RunSinkStage {
        job_id: 8,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        run_id: "sink-run-1".into(),
        plan,
        stage_scans: vec![encoded_scan.clone()],
        sink_credentials: vec![WireGrantEntry::new(
            "s3://sink-bucket/out",
            vec![
                ("s3.secret-access-key".into(), secret_key.into()),
                ("s3.session-token".into(), session_tok.into()),
            ],
            None,
        )],
        incoming_shuffle: Some(shuffle_spec.clone()),
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    let run_compaction = WireMessage::RunCompactionTask {
        job_id: 9,
        task_json: format!(r#"{{"storage_credentials":[["s3://lake",[["s3.secret-access-key","{compact_secret}"]],null]]}}"#).into_bytes(),
    };
    let coalesce = WireMessage::CoalesceShuffleSegments {
        job_id: 10,
        exchange_id: 3,
        output_attempt: 1,
        output_fragment: 0,
        num_buckets: 1,
        bucket_owners: vec![0],
        input_runs: vec![],
        object_store: shuffle_spec.clone(),
        memory_limit_bytes: None,
        deadline: Default::default(),
    };
    let auth = WireMessage::Authenticate {
        token: RpcAuthToken::new(rpc_secret),
    };
    let exec_cfg = ExecutionConfig {
        shuffle_uri: Some(format!(
            "https://svc:{uri_secret}@s3.example.com/cfg-shuffle?token={session_tok}"
        )),
        shuffle_credentials: vec![scan_grant.clone()],
        ..Default::default()
    };

    let forbidden = [
        access_id,
        secret_key,
        session_tok,
        rpc_secret,
        uri_secret,
        compact_secret,
        "s3.secret-access-key",
        "s3.session-token",
    ];
    let formatted_cases = [
        ("WireGrantEntry", format!("{scan_grant:?}")),
        ("WireGrantEntry#pretty", format!("{scan_grant:#?}")),
        ("ObjectStoreShuffleSpec", format!("{shuffle_spec:?}")),
        ("EncodedStageScan", format!("{encoded_scan:?}")),
        ("RunStage", format!("{run_stage:?}")),
        ("RunStage#pretty", format!("{run_stage:#?}")),
        ("RunSinkStage", format!("{run_sink:?}")),
        ("RunCompactionTask", format!("{run_compaction:?}")),
        ("CoalesceShuffleSegments", format!("{coalesce:?}")),
        ("Authenticate", format!("{auth:?}")),
        ("ExecutionConfig", format!("{exec_cfg:?}")),
        (
            "UnexpectedOtherError",
            format!("Unexpected message on worker: {run_sink:?}"),
        ),
    ];

    for (label, rendered) in &formatted_cases {
        for secret in forbidden {
            assert!(
                !rendered.contains(secret),
                "{label} Debug leaked secret {secret:?}: {rendered}"
            );
        }
    }
    // Verify diagnostic visibility of grant counts and safe location prefixes is preserved.
    assert!(
        formatted_cases[2]
            .1
            .contains("https://s3.example.com/shuffle")
    );
    assert!(formatted_cases[2].1.contains("s3://shuffle-bucket/run-1"));
    assert!(formatted_cases[2].1.contains("count: 1"));
    assert!(
        formatted_cases[3]
            .1
            .contains("s3://lake-bucket/sales/orders")
    );
    assert!(formatted_cases[6].1.contains("s3://sink-bucket/out"));
    assert!(
        formatted_cases[10]
            .1
            .contains("https://s3.example.com/cfg-shuffle")
    );

    // Verify wire rkyv encode/decode still round-trips exact credentials intact.
    let WireMessage::RunSinkStage {
        stage_scans,
        sink_credentials,
        incoming_shuffle,
        ..
    } = WireMessage::decode(&run_sink.encode()).unwrap()
    else {
        panic!("expected RunSinkStage");
    };
    assert_eq!(stage_scans[0].credentials, vec![scan_grant]);
    assert_eq!(sink_credentials.len(), 1);
    assert_eq!(sink_credentials[0].prefix(), "s3://sink-bucket/out");
    assert_eq!(sink_credentials[0].properties().len(), 2);
    assert_eq!(incoming_shuffle.unwrap().credentials.len(), 1);
}
