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

//! Fault-injection and malformed-input regression tests for distributed execution: the RPC
//! wire codec, shuffle chunk framing and compression, and the coordinator HTTP job lifecycle.

mod codec {
    use std::sync::Arc;

    use goose_exec::distributed::partition_store::FetchChunkRequest;
    use goose_exec::distributed::partition_store::FetchChunkResponse;
    use goose_exec::distributed::partition_store::FetchStatus;
    use goose_exec::distributed::protocol::BufReader;
    use goose_exec::distributed::protocol::ChunkPayload;
    use goose_exec::distributed::protocol::PROTOCOL_VERSION;
    use goose_exec::distributed::protocol::WireMessage;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Bitmap;
    use goose_vector::COMPRESSED_CHUNK_FLAG;
    use goose_vector::DictionaryVector;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    use goose_vector::decode_row_vector_chunk;
    use goose_vector::encode_row_vector_chunk;
    use goose_vector::row_vector_chunk_decode_reservation;
    use goose_vector::try_encode_row_vector_chunk_compressed;

    /// Deterministic xorshift stream so every corruption pattern is reproducible.
    pub(crate) struct Rng(u64);

    impl Rng {
        pub(crate) fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    fn column_cases() -> Vec<(DataType, Vec<ScalarValue>)> {
        let variant =
            |json: &str| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap());
        vec![
            (
                DataType::Boolean,
                vec![
                    ScalarValue::Boolean(true),
                    ScalarValue::Null(DataType::Boolean),
                    ScalarValue::Boolean(false),
                ],
            ),
            (
                DataType::Int8,
                vec![
                    ScalarValue::Int8(i8::MIN),
                    ScalarValue::Null(DataType::Int8),
                    ScalarValue::Int8(i8::MAX),
                ],
            ),
            (
                DataType::Int16,
                vec![
                    ScalarValue::Int16(i16::MIN),
                    ScalarValue::Int16(-1),
                    ScalarValue::Null(DataType::Int16),
                ],
            ),
            (
                DataType::Int32,
                vec![
                    ScalarValue::Null(DataType::Int32),
                    ScalarValue::Int32(i32::MIN),
                    ScalarValue::Int32(i32::MAX),
                ],
            ),
            (
                DataType::Int64,
                vec![
                    ScalarValue::Int64(i64::MIN),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(i64::MAX),
                ],
            ),
            (
                DataType::UInt8,
                vec![
                    ScalarValue::UInt8(u8::MAX),
                    ScalarValue::Null(DataType::UInt8),
                    ScalarValue::UInt8(0),
                ],
            ),
            (
                DataType::UInt16,
                vec![
                    ScalarValue::UInt16(u16::MAX),
                    ScalarValue::UInt16(1),
                    ScalarValue::Null(DataType::UInt16),
                ],
            ),
            (
                DataType::UInt32,
                vec![
                    ScalarValue::Null(DataType::UInt32),
                    ScalarValue::UInt32(u32::MAX),
                    ScalarValue::UInt32(0),
                ],
            ),
            (
                DataType::UInt64,
                vec![
                    ScalarValue::UInt64(u64::MAX),
                    ScalarValue::UInt64(0),
                    ScalarValue::Null(DataType::UInt64),
                ],
            ),
            (
                DataType::Float32,
                vec![
                    ScalarValue::Float32(f32::NAN),
                    ScalarValue::Float32(f32::NEG_INFINITY),
                    ScalarValue::Float32(-0.0),
                ],
            ),
            (
                DataType::Float64,
                vec![
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Null(DataType::Float64),
                    ScalarValue::Float64(f64::MAX),
                ],
            ),
            (
                DataType::Decimal(38, 4),
                vec![
                    ScalarValue::Decimal128(10_i128.pow(38) - 1, 38, 4),
                    ScalarValue::Null(DataType::Decimal(38, 4)),
                    ScalarValue::Decimal128(-(10_i128.pow(38) - 1), 38, 4),
                ],
            ),
            (
                DataType::Decimal(9, 2),
                vec![
                    ScalarValue::Decimal128(-12_345, 9, 2),
                    ScalarValue::Decimal128(0, 9, 2),
                    ScalarValue::Null(DataType::Decimal(9, 2)),
                ],
            ),
            (
                DataType::Utf8,
                vec![
                    ScalarValue::Utf8(String::new()),
                    ScalarValue::Utf8("a string long enough to leave the inline view".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            ),
            (
                DataType::Binary,
                vec![
                    ScalarValue::Binary(vec![0, 255, 0, 1]),
                    ScalarValue::Null(DataType::Binary),
                    ScalarValue::Binary(vec![7; 40]),
                ],
            ),
            (
                DataType::Variant,
                vec![
                    variant(r#"{"a":[1,2,{"b":null}],"c":"text"}"#),
                    ScalarValue::Null(DataType::Variant),
                    variant("-1.5e300"),
                ],
            ),
            (
                DataType::Date32,
                vec![
                    ScalarValue::Date32(i32::MIN),
                    ScalarValue::Date32(0),
                    ScalarValue::Null(DataType::Date32),
                ],
            ),
            (
                DataType::TimestampMicros,
                vec![
                    ScalarValue::TimestampMicros(i64::MAX),
                    ScalarValue::Null(DataType::TimestampMicros),
                    ScalarValue::TimestampMicros(-1),
                ],
            ),
            (DataType::Null, vec![ScalarValue::Null(DataType::Null); 3]),
        ]
    }

    /// One wide batch carrying every column type, plus all-NULL copies of each column.
    pub(crate) fn wide_batch() -> RowVector {
        let cases = column_cases();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (i, (data_type, values)) in cases.iter().enumerate() {
            fields.push(Field::new(format!("c{i}"), data_type.clone(), true));
            columns.push(Vector::from_scalars(data_type, values).unwrap());
            fields.push(Field::new(format!("n{i}"), data_type.clone(), true));
            columns.push(Vector::new_null(data_type.clone(), values.len()));
        }
        RowVector::new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    fn assert_same_rows(decoded: &[RowVector], expected: &[RowVector]) {
        assert_eq!(decoded.len(), expected.len());
        for (a, b) in decoded.iter().zip(expected) {
            assert_eq!(a.active_rows(), b.active_rows());
            let left: Vec<_> = a.active_indices().map(|row| a.get_row(row)).collect();
            let right: Vec<_> = b.active_indices().map(|row| b.get_row(row)).collect();
            // `ScalarValue` equality treats NaN as unequal, so compare a bit-exact rendering.
            assert_eq!(format!("{left:?}"), format!("{right:?}"));
        }
    }

    #[test]
    fn every_vector_type_round_trips_through_plain_and_compressed_chunks() {
        goose_io::ensure_wire_chunk_compression();
        let batch = wide_batch();
        let sliced = batch.slice(1, 2);
        let taken = batch.take(&[2, 0, 2]);
        let empty = batch.slice(0, 0);
        let selected = batch
            .clone()
            .with_selection(goose_vector::SelectivityVector::from_bitmap(
                Bitmap::from_bools(&[false, true, false]),
            ));
        let all = [batch, sliced, taken, empty, selected];
        let plain = encode_row_vector_chunk(&all);
        assert_same_rows(&decode_row_vector_chunk(&plain).unwrap(), &all);

        // Repeat the batch until the compressor engages, then decode the compressed frame.
        let many: Vec<_> = (0..64).flat_map(|_| all.iter().cloned()).collect();
        let compressed = try_encode_row_vector_chunk_compressed(&many).unwrap();
        let header = u32::from_le_bytes(compressed[..4].try_into().unwrap());
        assert_ne!(
            header & COMPRESSED_CHUNK_FLAG,
            0,
            "repetitive chunk compresses"
        );
        assert!(row_vector_chunk_decode_reservation(&compressed).unwrap() >= compressed.len());
        assert_same_rows(&decode_row_vector_chunk(&compressed).unwrap(), &many);
    }

    #[test]
    fn dictionary_and_constant_vectors_round_trip_with_null_slots() {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("x".into()),
                ScalarValue::Utf8("a much longer dictionary entry value".into()),
            ],
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Utf8, true),
            Field::new("k", DataType::Float64, true),
            Field::new("z", DataType::Int64, true),
        ]));
        let batch = RowVector::new(
            schema,
            vec![
                Vector::Dictionary(DictionaryVector {
                    indices: vec![1, 0, 1, 0].into(),
                    values: Arc::new(values.to_flat()),
                    nulls: Some(Bitmap::from_bools(&[true, false, true, true])),
                }),
                Vector::new_constant(ScalarValue::Float64(f64::NAN), 4),
                Vector::new_null(DataType::Int64, 4),
            ],
        )
        .unwrap();
        let all = [batch.clone(), batch.slice(1, 3), batch.take(&[3, 3])];
        assert_same_rows(
            &decode_row_vector_chunk(&encode_row_vector_chunk(&all)).unwrap(),
            &all,
        );
    }

    #[test]
    fn empty_chunks_and_zero_row_batches_round_trip() {
        goose_io::ensure_wire_chunk_compression();
        assert!(
            decode_row_vector_chunk(&encode_row_vector_chunk(&[]))
                .unwrap()
                .is_empty()
        );
        assert!(
            decode_row_vector_chunk(&try_encode_row_vector_chunk_compressed(&[]).unwrap())
                .unwrap()
                .is_empty()
        );
        let empty = wide_batch().slice(0, 0);
        let decoded =
            decode_row_vector_chunk(&encode_row_vector_chunk(std::slice::from_ref(&empty)))
                .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].num_rows, 0);
        assert_eq!(decoded[0].schema.fields.len(), empty.schema.fields.len());
    }

    #[test]
    fn malformed_compressed_chunk_headers_fail_cleanly() {
        goose_io::ensure_wire_chunk_compression();
        let compressed = {
            let many: Vec<_> = (0..64).map(|_| wide_batch()).collect();
            try_encode_row_vector_chunk_compressed(&many).unwrap()
        };
        let header = u32::from_le_bytes(compressed[..4].try_into().unwrap());
        let claimed = u32::from_le_bytes(compressed[4..8].try_into().unwrap());
        assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
        let with = |count: u32, claimed: u32, body: &[u8]| {
            let mut out = count.to_le_bytes().to_vec();
            out.extend_from_slice(&claimed.to_le_bytes());
            out.extend_from_slice(body);
            out
        };
        let body = &compressed[8..];
        let cases = [
            // Empty compressed payload behind a plausible header.
            with(header, claimed, &[]),
            // Zero claimed length and zero batch count with the compressed flag set.
            with(header, 0, body),
            with(COMPRESSED_CHUNK_FLAG, claimed, body),
            // The claimed length disagrees with the compressed block in both directions.
            with(header, claimed - 1, body),
            with(header, claimed + 1, body),
            // A claimed length far above any block the payload could expand into.
            with(header, !COMPRESSED_CHUNK_FLAG, body),
            with(header, 256 << 20, &body[..16]),
            // Batch count larger than the decompressed frames.
            with((header + 1) | COMPRESSED_CHUNK_FLAG, claimed, body),
            // Incompressible random bytes advertised as compressed.
            with(header, claimed, &{
                let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
                (0..body.len())
                    .map(|_| rng.next() as u8)
                    .collect::<Vec<_>>()
            }),
            // Truncated in the middle of the compressed block.
            with(header, claimed, &body[..body.len() / 2]),
            // Header truncated before the claimed length.
            compressed[..6].to_vec(),
        ];
        for (i, case) in cases.iter().enumerate() {
            let err = decode_row_vector_chunk(case)
                .err()
                .unwrap_or_else(|| panic!("case {i} decoded a malformed chunk"));
            assert_eq!(err.code, ErrorCode::DataCorruption, "case {i}: {err:?}");
        }
    }

    #[test]
    fn truncated_and_bit_flipped_chunks_never_panic() {
        goose_io::ensure_wire_chunk_compression();
        let plain = encode_row_vector_chunk(&[wide_batch(), wide_batch().slice(2, 1)]);
        let many: Vec<_> = (0..16).map(|_| wide_batch()).collect();
        let compressed = try_encode_row_vector_chunk_compressed(&many).unwrap();
        let mut rng = Rng(7);
        for frame in [&plain, &compressed] {
            for len in 0..frame.len() {
                assert!(decode_row_vector_chunk(&frame[..len]).is_err());
            }
            for _ in 0..2_000 {
                let mut corrupt = frame.clone();
                let at = rng.next() as usize % corrupt.len();
                corrupt[at] ^= 1 << (rng.next() % 8);
                // Any outcome but a panic is acceptable for a single flipped bit.
                let _ = decode_row_vector_chunk(&corrupt);
                let _ = row_vector_chunk_decode_reservation(&corrupt);
            }
        }
    }

    fn sample_messages() -> Vec<WireMessage> {
        let chunk = encode_row_vector_chunk(&[wide_batch()]);
        vec![
            WireMessage::ping(),
            WireMessage::error(ErrorCode::Cancelled, "cancelled by client"),
            WireMessage::error(ErrorCode::Timeout, "Job timed out"),
            WireMessage::CancelJob { job_id: u64::MAX },
            WireMessage::ClearJob { job_id: 0 },
            WireMessage::OpenDataChannel,
            WireMessage::OpenDataChannelAck,
            WireMessage::FetchShuffleChunk {
                req: FetchChunkRequest {
                    job_id: 1,
                    exchange_id: 2,
                    attempt_id: 3,
                    partition_id: u16::MAX - 1,
                    byte_offset: 128,
                    end_offset: 1 << 20,
                    max_bytes: 65_536,
                    wait_ms: 10,
                    pipelined: true,
                },
            },
            WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::MoreData,
                    next_offset: chunk.len() as u64,
                    chunks: vec![
                        ChunkPayload::from(chunk.clone()),
                        ChunkPayload::from(Vec::new()),
                    ],
                },
            },
            WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::Eof,
                    next_offset: 0,
                    chunks: vec![ChunkPayload::from(chunk)],
                },
            },
            WireMessage::ChargeScanBytes {
                job_id: 1,
                worker: "w-0".into(),
                bytes: u64::MAX,
                desired_bytes: 42,
                refund_bytes: 7,
            },
            WireMessage::ScanCreditGranted { granted_bytes: 42 },
        ]
    }

    #[test]
    fn wire_messages_round_trip_and_reject_every_truncation() {
        for message in sample_messages() {
            let bytes = message.encode();
            let decoded = WireMessage::decode(&bytes).unwrap();
            assert_eq!(decoded.encode(), bytes, "{message:?}");
            for len in 0..bytes.len() {
                let err = WireMessage::decode(&bytes[..len])
                    .err()
                    .unwrap_or_else(|| panic!("prefix {len} of {message:?} decoded"));
                assert_eq!(err.code, ErrorCode::DataCorruption);
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(WireMessage::decode(&trailing).is_err());
        }
    }

    #[test]
    fn unknown_tags_versions_and_random_frames_fail_without_panicking() {
        for tag in 0..=u8::MAX {
            // A bare tag must either decode a payload-free message or fail; never panic.
            let _ = WireMessage::decode(&[tag]);
        }
        let err = WireMessage::decode(&[200, 1, 2, 3]).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
        // A pong from a peer speaking another protocol version is a clean error.
        let mut pong = WireMessage::Pong {
            instance_id: 1,
            cpu_cores: 2,
            slot_capacity: 3,
            active_tasks: 0,
        }
        .encode();
        pong[1..5].copy_from_slice(&(PROTOCOL_VERSION + 1).to_le_bytes());
        assert!(
            WireMessage::decode(&pong)
                .unwrap_err()
                .message
                .contains("version")
        );
        // An error frame with an unknown error code is rejected rather than remapped.
        assert!(WireMessage::decode(&[7, 0xff, 0, 0, 0, 0]).is_err());

        let mut rng = Rng(0xdead_beef);
        let samples: Vec<Vec<u8>> = sample_messages().iter().map(WireMessage::encode).collect();
        for _ in 0..20_000 {
            let base = &samples[rng.next() as usize % samples.len()];
            let mut corrupt = base.clone();
            for _ in 0..1 + rng.next() % 4 {
                let at = rng.next() as usize % corrupt.len();
                corrupt[at] = rng.next() as u8;
            }
            let _ = WireMessage::decode(&corrupt);
            let len = 1 + rng.next() as usize % 64;
            let noise: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            let _ = WireMessage::decode(&noise);
        }
    }

    #[test]
    fn huge_claimed_collection_lengths_do_not_allocate() {
        // A u32::MAX element count behind every collection-bearing tag must fail on bounds,
        // not reserve gigabytes of memory before reading the elements.
        for tag in 0..=u8::MAX {
            let mut frame = vec![tag];
            for _ in 0..8 {
                frame.extend_from_slice(&u32::MAX.to_le_bytes());
            }
            let _ = WireMessage::decode(&frame);
        }
        let mut reader = BufReader::new(&[0xff, 0xff, 0xff, 0xff]);
        assert!(reader.bytes().is_err());
        let mut reader = BufReader::new(&[0xff, 0xff, 0xff, 0xff, b'a']);
        assert!(reader.str().is_err());
        let mut reader = BufReader::new(&[2, 0, 0, 0, 0xff, 0xfe]);
        assert_eq!(
            reader.str().unwrap_err().code,
            ErrorCode::DataCorruption,
            "invalid UTF-8"
        );
    }

    #[test]
    fn deeply_nested_plans_and_expressions_hit_the_depth_limit() {
        use goose_exec::distributed::protocol::decode_expr;
        use goose_exec::distributed::protocol::decode_physical_plan;
        // Expression tag 4 is a cast that recurses into its child before its type, and
        // tag 3 is a unary expression that reads its operator first.
        for head in [vec![4u8], vec![3u8, 0]] {
            let frame: Vec<u8> = head
                .iter()
                .copied()
                .cycle()
                .take(head.len() * 100_000)
                .collect();
            let err = decode_expr(&mut BufReader::new(&frame)).unwrap_err();
            assert_eq!(err.code, ErrorCode::DataCorruption);
        }
        for tag in 0..=u8::MAX {
            let frame = vec![tag; 100_000];
            let _ = decode_physical_plan(&mut BufReader::new(&frame));
            let _ = decode_expr(&mut BufReader::new(&frame));
        }
    }
}

mod distributed {
    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use goose_control::ControlPlane;
    use goose_control::ControlPlaneConfig;
    use goose_control::QueryExecutionResponse;
    use goose_control::RoutingMode;
    use goose_exec::ExecutionConfig;
    use goose_exec::distributed::WorkerNode;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_test_utils::ResultPolicy;
    use goose_test_utils::comparison::compare_batches;
    use goose_test_utils::comparison::compare_schemas;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    pub(crate) struct Scratch(PathBuf);

    impl Scratch {
        pub(crate) fn new(label: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("goose-{label}-{}", goose_io::new_run_id()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn write_table(dir: &Scratch, name: &str, schema: &Schema, columns: Vec<Vec<ScalarValue>>) {
        let rows = columns.first().map_or(0, Vec::len);
        let vectors = schema
            .fields
            .iter()
            .zip(&columns)
            .map(|(field, values)| Vector::from_scalars(&field.data_type, values).unwrap())
            .collect();
        let batch = RowVector::new_with_rows(Arc::new(schema.clone()), vectors, rows).unwrap();
        let batches = if rows == 0 { Vec::new() } else { vec![batch] };
        goose_io::write_parquet_file(
            &dir.0.join(format!("{name}.parquet")),
            schema,
            &batches,
            4_096,
        )
        .unwrap();
    }

    /// Facts with NULL and NaN values, an empty table, an all-NULL table and a wide table.
    fn write_tables(dir: &Scratch) {
        let rows = 20_000usize;
        let facts = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("g", DataType::Utf8, true),
            Field::new("v", DataType::Float64, true),
            Field::new("d", DataType::Decimal(18, 2), true),
        ]);
        write_table(
            dir,
            "facts",
            &facts,
            vec![
                (0..rows)
                    .map(|i| {
                        if i % 17 == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64((i % 997) as i64)
                        }
                    })
                    .collect(),
                (0..rows)
                    .map(|i| {
                        if i % 13 == 0 {
                            ScalarValue::Null(DataType::Utf8)
                        } else {
                            ScalarValue::Utf8(format!("group-{}", i % 31))
                        }
                    })
                    .collect(),
                (0..rows)
                    .map(|i| match i % 11 {
                        0 => ScalarValue::Float64(f64::NAN),
                        1 => ScalarValue::Null(DataType::Float64),
                        _ => ScalarValue::Float64(i as f64 / 8.0),
                    })
                    .collect(),
                (0..rows)
                    .map(|i| ScalarValue::Decimal128(i as i128 * 7 - 5_000, 18, 2))
                    .collect(),
            ],
        );
        let dims = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("name", DataType::Utf8, false),
        ]);
        write_table(
            dir,
            "dims",
            &dims,
            vec![
                (0..500)
                    .map(|i| {
                        if i == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64(i * 2)
                        }
                    })
                    .collect(),
                (0..500)
                    .map(|i| ScalarValue::Utf8(format!("dim-{i}")))
                    .collect(),
            ],
        );
        write_table(dir, "empty", &dims, vec![Vec::new(), Vec::new()]);
        write_table(
            dir,
            "nulls",
            &dims,
            vec![
                vec![ScalarValue::Null(DataType::Int64); 300],
                (0..300)
                    .map(|i| ScalarValue::Utf8(format!("n{i}")))
                    .collect(),
            ],
        );
        let wide_fields: Vec<_> = (0..64)
            .map(|c| Field::new(format!("c{c}"), DataType::Int64, true))
            .collect();
        let wide_columns = (0..64)
            .map(|c| {
                (0..2_000)
                    .map(|r| {
                        if (r + c) % 9 == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64((r * 64 + c) as i64 % 101)
                        }
                    })
                    .collect()
            })
            .collect();
        write_table(dir, "wide", &Schema::new(wide_fields), wide_columns);
    }

    fn coordinator(dir: &Scratch) -> ControlPlane {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            mode: "coordinator".into(),
            scale_out_threshold_bytes: 0,
            num_threads: 2,
            ..Default::default()
        });
        for name in ["facts", "dims", "empty", "nulls", "wide"] {
            control
                .catalog
                .register_parquet(name, vec![dir.0.join(format!("{name}.parquet"))])
                .unwrap();
        }
        control
    }

    pub(crate) fn worker() -> WorkerNode {
        WorkerNode::start_with_storage(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(2),
            goose_io::io_storage_provider(),
        )
        .unwrap()
    }

    fn assert_results(
        sql: &str,
        expected: &QueryExecutionResponse,
        actual: &QueryExecutionResponse,
    ) {
        let policy = if sql.contains("ORDER BY") {
            ResultPolicy::ordered()
        } else {
            ResultPolicy::unordered()
        };
        compare_schemas(&expected.schema, &actual.schema)
            .and_then(|()| compare_batches(&expected.batches, &actual.batches, &policy))
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
    }

    const EDGE_QUERIES: &[&str] = &[
        "SELECT k, COUNT(*), SUM(v), MIN(d), MAX(g) FROM facts GROUP BY k",
        "SELECT g, COUNT(DISTINCT k), AVG(d) FROM facts GROUP BY g",
        "SELECT f.k, d.name, f.v FROM facts f JOIN dims d ON f.k = d.k WHERE f.k < 40",
        "SELECT d.k, COUNT(f.k) FROM dims d LEFT JOIN facts f ON f.k = d.k GROUP BY d.k",
        "SELECT k, v FROM facts ORDER BY v DESC NULLS LAST, k LIMIT 25",
        "SELECT DISTINCT g FROM facts",
        "SELECT COUNT(*), SUM(k), MIN(name) FROM empty",
        "SELECT k, COUNT(*) FROM empty GROUP BY k",
        "SELECT f.k, e.name FROM facts f JOIN empty e ON f.k = e.k",
        "SELECT f.k, e.name FROM facts f LEFT JOIN empty e ON f.k = e.k WHERE f.k < 3",
        "SELECT k, COUNT(*), MIN(name) FROM nulls GROUP BY k",
        "SELECT n.name, d.name FROM nulls n JOIN dims d ON n.k = d.k",
        "SELECT COUNT(*) FROM facts WHERE k IN (SELECT k FROM nulls)",
        "SELECT COUNT(*) FROM facts WHERE k NOT IN (SELECT k FROM dims WHERE k IS NOT NULL)",
        "SELECT c0, c63, SUM(c1 + c62), COUNT(c31) FROM wide GROUP BY c0, c63",
        // Nine keys distinguish all null patterns in the wide fixture.
        "SELECT * FROM wide ORDER BY c0, c1, c2, c3, c4, c5, c6, c7, c8 LIMIT 7",
        "SELECT k FROM facts WHERE k > 10000",
        "SELECT g, k FROM facts WHERE k = 5 UNION ALL SELECT name, k FROM empty",
        "SELECT v, COUNT(*) FROM facts WHERE v IS NULL OR v <> v GROUP BY v",
    ];

    #[test]
    fn edge_shaped_queries_match_local_results_across_workers() {
        let dir = Scratch::new("dist-fault-edges");
        write_tables(&dir);
        let local = coordinator(&dir);
        let dist = coordinator(&dir);
        let workers: Vec<_> = (0..3).map(|_| worker()).collect();
        for (i, worker) in workers.iter().enumerate() {
            dist.register_worker(format!("w{i}"), worker.addr(), None, 2)
                .unwrap();
        }
        for sql in EDGE_QUERIES {
            let expected = local.execute_sql(sql, None).unwrap();
            assert_eq!(expected.routing_mode, RoutingMode::LocalScaleUp);
            let actual = dist.execute_sql(sql, None).unwrap();
            assert_eq!(
                actual.routing_mode,
                RoutingMode::DistributedCluster,
                "{sql}"
            );
            assert_results(sql, &expected, &actual);
        }
        for worker in &workers {
            wait_idle(worker);
        }
    }

    fn wait_idle(worker: &WorkerNode) {
        for _ in 0..1_000 {
            if worker.active_tasks() == 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "worker {} kept {} active tasks",
            worker.addr(),
            worker.active_tasks()
        );
    }

    /// Byte-level TCP relay in front of a worker. Once tripped, it resets every relayed
    /// connection and refuses new ones, which looks like a crashed or partitioned worker.
    pub(crate) struct FaultyRelay {
        pub(crate) addr: String,
        tripped: Arc<AtomicBool>,
        closed: Arc<AtomicBool>,
        connections: Arc<Mutex<Vec<TcpStream>>>,
        acceptor: Option<std::thread::JoinHandle<()>>,
    }

    impl FaultyRelay {
        /// Trips automatically after a single client write of at least `trip_bytes`.
        pub(crate) fn start(target: String, trip_bytes: usize) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let tripped = Arc::new(AtomicBool::new(false));
            let closed = Arc::new(AtomicBool::new(false));
            let connections = Arc::new(Mutex::new(Vec::new()));
            let mut relay = Self {
                addr,
                tripped: tripped.clone(),
                closed: closed.clone(),
                connections: connections.clone(),
                acceptor: None,
            };
            relay.acceptor = Some(std::thread::spawn(move || {
                for client in listener.incoming() {
                    if closed.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(client) = client else { continue };
                    if tripped.load(Ordering::Acquire) {
                        let _ = client.shutdown(Shutdown::Both);
                        continue;
                    }
                    let Ok(server) = TcpStream::connect(&target) else {
                        continue;
                    };
                    {
                        let mut open = connections.lock().unwrap();
                        open.push(client.try_clone().unwrap());
                        open.push(server.try_clone().unwrap());
                    }
                    let pump = |mut from: TcpStream, mut to: TcpStream, upstream: bool| {
                        let tripped = tripped.clone();
                        let connections = connections.clone();
                        std::thread::spawn(move || {
                            let mut buf = vec![0u8; 64 * 1024];
                            loop {
                                let n = match from.read(&mut buf) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                if tripped.load(Ordering::Acquire)
                                    || to.write_all(&buf[..n]).is_err()
                                {
                                    break;
                                }
                                if upstream && n >= trip_bytes {
                                    trip(&tripped, &connections);
                                    break;
                                }
                            }
                            let _ = to.shutdown(Shutdown::Write);
                        });
                    };
                    pump(
                        client.try_clone().unwrap(),
                        server.try_clone().unwrap(),
                        true,
                    );
                    pump(server, client, false);
                }
            }));
            relay
        }

        pub(crate) fn trip(&self) {
            trip(&self.tripped, &self.connections);
        }

        pub(crate) fn tripped(&self) -> bool {
            self.tripped.load(Ordering::Acquire)
        }
    }

    fn trip(tripped: &AtomicBool, connections: &Mutex<Vec<TcpStream>>) {
        tripped.store(true, Ordering::Release);
        for stream in connections.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    impl Drop for FaultyRelay {
        fn drop(&mut self) {
            self.trip();
            // Wake the blocked acceptor with a final connection so it observes the close.
            self.closed.store(true, Ordering::Release);
            let _ = TcpStream::connect(&self.addr);
            if let Some(acceptor) = self.acceptor.take() {
                acceptor.join().unwrap();
            }
        }
    }

    const HEAVY_QUERY: &str = "SELECT f.g, d.name, COUNT(*), SUM(f.v) \
         FROM facts f JOIN dims d ON f.k = d.k GROUP BY f.g, d.name";

    #[test]
    fn worker_lost_mid_stage_fails_fast_or_recovers_and_leaks_nothing() {
        let dir = Scratch::new("dist-fault-loss");
        write_tables(&dir);
        let expected = coordinator(&dir).execute_sql(HEAVY_QUERY, None).unwrap();
        let healthy: Vec<_> = (0..2).map(|_| worker()).collect();
        let victim = worker();
        // Stage requests carry a plan and scan descriptors; control messages stay small.
        let relay = FaultyRelay::start(victim.addr(), 256);
        let dist = coordinator(&dir);
        for (i, worker) in healthy.iter().enumerate() {
            dist.register_worker(format!("h{i}"), worker.addr(), None, 2)
                .unwrap();
        }
        dist.register_worker("victim".into(), relay.addr.clone(), None, 2)
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let query = std::thread::spawn({
            let dist = dist.clone();
            move || {
                let outcome = dist.execute_sql(HEAVY_QUERY, None);
                let _ = tx.send(());
                outcome
            }
        });
        rx.recv_timeout(Duration::from_secs(120))
            .expect("a query that lost a worker must finish instead of hanging");
        match query.join().unwrap() {
            // Stage recovery may finish the query on the surviving workers; the answer must
            // then be exactly the local one.
            Ok(response) => assert_results(HEAVY_QUERY, &expected, &response),
            Err(error) => assert!(!error.message.is_empty()),
        }
        assert!(relay.tripped(), "the victim never received a stage request");
        for worker in &healthy {
            wait_idle(worker);
        }
        wait_idle(&victim);
        // The surviving workers still serve a fresh coordinator with correct results.
        let fresh = coordinator(&dir);
        for (i, worker) in healthy.iter().enumerate() {
            fresh
                .register_worker(format!("h{i}"), worker.addr(), None, 2)
                .unwrap();
        }
        let result = fresh.execute_sql(HEAVY_QUERY, None).unwrap();
        assert_eq!(result.routing_mode, RoutingMode::DistributedCluster);
        assert_results(HEAVY_QUERY, &expected, &result);
    }

    #[test]
    fn cancellation_storm_terminates_every_query_and_drains_workers() {
        let dir = Scratch::new("dist-fault-cancel");
        write_tables(&dir);
        let expected = coordinator(&dir).execute_sql(HEAVY_QUERY, None).unwrap();
        let workers: Vec<_> = (0..3).map(|_| worker()).collect();
        let dist = coordinator(&dir);
        for (i, worker) in workers.iter().enumerate() {
            dist.register_worker(format!("w{i}"), worker.addr(), None, 2)
                .unwrap();
        }
        // Cancel before submission, during planning and dispatch, and during shuffle and
        // result transfer; several queries overlap so cancellations race each other.
        let delays_ms = [0u64, 0, 1, 2, 5, 10, 20, 40, 80, 160];
        let handles: Vec<_> = delays_ms
            .iter()
            .enumerate()
            .map(|(i, &delay)| {
                let dist = dist.clone();
                std::thread::spawn(move || {
                    let cancel = Arc::new(AtomicBool::new(i == 0));
                    let canceller = {
                        let cancel = cancel.clone();
                        std::thread::spawn(move || {
                            std::thread::sleep(Duration::from_millis(delay));
                            cancel.store(true, Ordering::Release);
                            // Cancelling twice is harmless.
                            cancel.store(true, Ordering::Release);
                        })
                    };
                    let outcome = dist.execute_sql_with_cancel(HEAVY_QUERY, None, cancel);
                    canceller.join().unwrap();
                    outcome
                })
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let outcomes: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            let _ = tx.send(());
            outcomes
        });
        rx.recv_timeout(Duration::from_secs(120))
            .expect("cancelled queries must terminate");
        for outcome in waiter.join().unwrap() {
            match outcome {
                Ok(response) => assert_results(HEAVY_QUERY, &expected, &response),
                Err(error) => assert_eq!(
                    error.code,
                    goose_ir::ErrorCode::Cancelled,
                    "{}",
                    error.message
                ),
            }
        }
        for worker in &workers {
            wait_idle(worker);
        }
        let result = dist.execute_sql(HEAVY_QUERY, None).unwrap();
        assert_eq!(result.routing_mode, RoutingMode::DistributedCluster);
        assert_results(HEAVY_QUERY, &expected, &result);
    }
}

mod http {
    use std::sync::Arc;
    use std::time::Duration;

    use goose_control::BearerToken;
    use goose_control::ControlPlane;
    use goose_control::ControlPlaneConfig;
    use goose_control::HttpControlServer;
    use goose_control::JobOptions;
    use goose_control::MemoryJobStore;
    use goose_control::http_request;
    use serde_json::Value;
    use serde_json::json;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    const TOKEN: &str = "dist-fault-token";

    struct Server {
        addr: std::net::SocketAddr,
        shutdown: asyncband::shutdown::Shutdown,
        task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
        _dir: super::distributed::Scratch,
    }

    impl Server {
        async fn start() -> Self {
            let dir = super::distributed::Scratch::new("dist-fault-http");
            let control = ControlPlane::new(ControlPlaneConfig {
                num_threads: 2,
                ..Default::default()
            })
            .with_job_store(
                Arc::new(MemoryJobStore::new(64)),
                JobOptions {
                    auth: Some(BearerToken::new(TOKEN.into()).unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
            let server = HttpControlServer::bind("127.0.0.1:0", control)
                .await
                .unwrap();
            let addr = server.local_addr();
            let (shutdown, guard) = asyncband::shutdown::new();
            let task = tokio::spawn(server.serve(guard.watch()));
            Self {
                addr,
                shutdown,
                task,
                _dir: dir,
            }
        }

        fn url(&self) -> String {
            format!("http://{}", self.addr)
        }

        async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
            let bytes = body.map(|b| serde_json::to_vec(&b).unwrap());
            let r = http_request(
                method,
                &format!("{}{path}", self.url()),
                bytes.as_deref(),
                &[
                    ("Authorization", &format!("Bearer {TOKEN}")),
                    ("Accept", "application/json"),
                ],
            )
            .await
            .unwrap();
            (
                r.status,
                serde_json::from_slice(&r.body).unwrap_or(Value::Null),
            )
        }

        /// Sends raw bytes and returns everything the server writes until it closes.
        async fn raw(&self, request: &[u8]) -> String {
            let mut peer = TcpStream::connect(self.addr).await.unwrap();
            peer.write_all(request).await.unwrap();
            let mut out = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), peer.read_to_end(&mut out))
                .await
                .expect("the server answers and closes a malformed request")
                .unwrap_or_default();
            String::from_utf8_lossy(&out).into_owned()
        }

        async fn healthy(&self) {
            let r = http_request("GET", &format!("{}/healthz", self.url()), None, &[])
                .await
                .unwrap();
            assert_eq!(r.status, 200);
        }

        async fn stop(self) {
            self.shutdown.request_shutdown();
            self.task.await.unwrap().unwrap();
        }
    }

    fn status(response: &str) -> u16 {
        response
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or_else(|| panic!("no status line in {response:?}"))
    }

    async fn finished_job(server: &Server, sql: &str) -> String {
        let (code, job) = server
            .call("POST", "/api/v1/jobs", Some(json!({ "sql": sql })))
            .await;
        assert!(matches!(code, 200 | 202), "{job}");
        let id = job["job_id"].as_str().unwrap();
        for _ in 0..500 {
            let (_, job) = server
                .call("GET", &format!("/api/v1/jobs/{id}"), None)
                .await;
            if job["state"] == "SUCCEEDED" {
                return id.to_owned();
            }
            assert!(!["FAILED", "CANCELLED"].contains(&job["state"].as_str().unwrap()));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("job {id} did not finish");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn malformed_requests_get_clean_errors_and_the_server_survives() {
        let server = Server::start().await;
        let auth = format!("Authorization: Bearer {TOKEN}\r\n");
        let post = |extra: &str, body: &str| {
            format!(
                "POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\n{auth}Connection: close\r\nContent-Type: application/json\r\n{extra}\r\n{body}"
            )
        };
        let cases: Vec<(String, u16)> = vec![
            ("GARBAGE\r\n\r\n".into(), 400),
            ("GET  HTTP/1.1\r\nHost: x\r\n\r\n".into(), 400),
            ("GET /healthz HTTP/2.0\r\nHost: x\r\n\r\n".into(), 400),
            ("GET /healthz HTTP/1.1\r\n\r\n".into(), 400),
            ("GET /healthz HTTP/1.1\r\nHost: x\r\nBad Header\r\n\r\n".into(), 400),
            (post("Content-Length: abc\r\n", ""), 400),
            (post("Content-Length: -1\r\n", ""), 400),
            (post("Content-Length: 99999999999999999999999\r\n", ""), 400),
            (post("Content-Length: 2\r\nContent-Length: 2\r\n", "{}"), 400),
            (post("Content-Length: 1073741824\r\n", ""), 413),
            (post("Transfer-Encoding: chunked\r\n", "0\r\n\r\n"), 400),
            (post("Content-Length: 9\r\n", "{not json"), 400),
            (post("Content-Length: 2\r\n", "[]"), 400),
            (
                format!("POST /api/v1/jobs HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\nContent-Length: 2\r\n\r\n{{}}"),
                415,
            ),
            (
                format!("GET /api/v1/jobs/18446744073709551615 HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n"),
                404,
            ),
            (
                format!("GET /api/v1/jobs/not-a-number HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n"),
                404,
            ),
            (
                format!("DELETE /api/v1/jobs/987654 HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n"),
                404,
            ),
            (
                "GET /api/v1/jobs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer wrong\r\nConnection: close\r\n\r\n".into(),
                401,
            ),
        ];
        for (request, expected) in &cases {
            let response = server.raw(request.as_bytes()).await;
            assert_eq!(status(&response), *expected, "{request:?} -> {response}");
        }
        // A header block that is not UTF-8 is rejected.
        let response = server
            .raw(b"GET /healthz HTTP/1.1\r\nHost: \xff\xfe\r\n\r\n")
            .await;
        assert_eq!(status(&response), 400);
        server.healthy().await;
        server.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn oversized_body_with_a_wrong_token_is_refused_before_upload() {
        let server = Server::start().await;
        let mut peer = TcpStream::connect(server.addr).await.unwrap();
        // Only the headers are sent. A server that waits for the declared megabyte before
        // checking the credential would hold this connection until its read deadline.
        peer.write_all(
            b"POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer guessed\r\nContent-Length: 1048576\r\n\r\n",
        )
        .await
        .unwrap();
        let mut out = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), peer.read_to_end(&mut out))
            .await
            .expect("an unauthenticated upload is refused without reading the body")
            .unwrap();
        assert_eq!(status(&String::from_utf8_lossy(&out)), 401);
        // The real token can still upload a large body.
        let padding = " ".repeat(200 * 1024);
        let body = format!(r#"{{"sql":"SELECT 1 AS one"{padding}}}"#);
        let r = http_request(
            "POST",
            &format!("{}/api/v1/jobs", server.url()),
            Some(body.as_bytes()),
            &[("Authorization", &format!("Bearer {TOKEN}"))],
        )
        .await
        .unwrap();
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        server.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn http_1_0_result_stream_is_close_delimited_not_chunked() {
        let server = Server::start().await;
        let id = finished_job(&server, "SELECT 42 AS n UNION ALL SELECT 43").await;
        let path = format!("/api/v1/jobs/{id}/results");
        let request = |version: &str| {
            format!(
                "GET {path} {version}\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\nAccept: text/csv\r\nConnection: close\r\n\r\n"
            )
        };
        let chunked = server.raw(request("HTTP/1.1").as_bytes()).await;
        assert_eq!(status(&chunked), 200, "{chunked}");
        assert!(
            chunked
                .to_ascii_lowercase()
                .contains("transfer-encoding: chunked")
        );
        let plain = server.raw(request("HTTP/1.0").as_bytes()).await;
        assert_eq!(status(&plain), 200, "{plain}");
        let (head, body) = plain.split_once("\r\n\r\n").unwrap();
        assert!(
            !head.to_ascii_lowercase().contains("transfer-encoding"),
            "{head}"
        );
        assert!(
            head.to_ascii_lowercase().contains("connection: close"),
            "{head}"
        );
        // The HTTP/1.0 body is exactly the payload: no chunk sizes and no terminator.
        let lines: Vec<_> = body.lines().collect();
        assert_eq!(lines.len(), 3, "{body:?}");
        assert!(
            lines[1..].contains(&"42") && lines[1..].contains(&"43"),
            "{body:?}"
        );
        // An HTTP/1.0 peer asking to keep the connection alive still gets a close-delimited
        // stream: the server downgrades to `Connection: close` and closes the socket, which
        // `raw` observes as end of input within its deadline.
        let keep_alive = request("HTTP/1.0").replace("Connection: close", "Connection: keep-alive");
        let response = server.raw(keep_alive.as_bytes()).await;
        assert_eq!(status(&response), 200, "{response}");
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let head = head.to_ascii_lowercase();
        assert!(head.contains("connection: close"), "{head}");
        assert!(!head.contains("transfer-encoding"), "{head}");
        assert_eq!(body, plain.split_once("\r\n\r\n").unwrap().1);
        server.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_submissions_polls_cancels_and_early_disconnects() {
        let server = Arc::new(Server::start().await);
        let mut tasks = Vec::new();
        for i in 0..24u64 {
            let server = server.clone();
            tasks.push(tokio::spawn(async move {
                let sql = format!("SELECT {i} AS n UNION ALL SELECT {i} + 1");
                let (code, job) = server
                    .call(
                        "POST",
                        "/api/v1/jobs",
                        Some(json!({ "sql": sql, "wait_ms": 0 })),
                    )
                    .await;
                assert!(matches!(code, 200 | 202), "{job}");
                let id = job["job_id"].as_str().unwrap();
                let path = format!("/api/v1/jobs/{id}");
                match i % 3 {
                    0 => {
                        // Cancel twice and once more after the job ends.
                        for _ in 0..2 {
                            let (code, _) = server.call("DELETE", &path, None).await;
                            assert!(matches!(code, 200 | 409), "cancel -> {code}");
                        }
                    }
                    1 => {
                        // Request a result stream and hang up before reading it.
                        let mut peer = TcpStream::connect(server.addr).await.unwrap();
                        let request = format!("GET {path}/results?wait_ms=1000 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {TOKEN}\r\nAccept: text/csv\r\n\r\n");
                        let _ = peer.write_all(request.as_bytes()).await;
                        drop(peer);
                    }
                    _ => {}
                }
                let state = loop {
                    let (code, job) = server.call("GET", &path, None).await;
                    assert_eq!(code, 200);
                    let state = job["state"].as_str().unwrap().to_owned();
                    if ["SUCCEEDED", "FAILED", "CANCELLED"].contains(&state.as_str()) {
                        break state;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                let (code, _) = server.call("DELETE", &path, None).await;
                assert!(matches!(code, 200 | 409), "late cancel -> {code}");
                (i, state)
            }));
        }
        for task in tasks {
            let (i, state) = tokio::time::timeout(Duration::from_secs(60), task)
                .await
                .expect("job lifecycle finished")
                .unwrap();
            if i % 3 != 0 {
                assert_eq!(state, "SUCCEEDED", "job {i}");
            }
        }
        server.healthy().await;
        let (_, jobs) = server.call("GET", "/api/v1/jobs", None).await;
        assert!(jobs.to_string().len() < 1 << 20);
        Arc::try_unwrap(server).ok().unwrap().stop().await;
    }

    /// Exhausting descriptors would disturb tests running in parallel, so this test re-runs
    /// itself in a child process with a lowered descriptor limit.
    #[cfg(target_os = "linux")]
    #[test]
    fn accept_failures_do_not_stop_the_server() {
        const CHILD: &str = "GOOSE_HTTP_ACCEPT_FD_CHILD";
        if goose_ir::GlobalContext::current()
            .env_var_os(CHILD)
            .is_none()
        {
            let output = std::process::Command::new("sh")
                .arg("-c")
                .arg(r#"ulimit -n 256 && exec "$0" --exact distributed_faults::http::accept_failures_do_not_stop_the_server --nocapture --test-threads 1"#)
                .arg(std::env::current_exe().unwrap())
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let server = Server::start().await;
                server.healthy().await;
                // Exhaust the descriptor table, free one slot for the client socket, and
                // connect: the server's accept then fails with a descriptor-limit error.
                let mut held = Vec::new();
                while let Ok(file) = std::fs::File::open("/dev/null") {
                    held.push(file);
                }
                assert!(!held.is_empty());
                held.pop();
                let pending = std::net::TcpStream::connect(server.addr).unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert!(
                    !server.task.is_finished(),
                    "an accept error stopped the server"
                );
                drop(held);
                drop(pending);
                server.healthy().await;
                server.stop().await;
            });
    }
}
