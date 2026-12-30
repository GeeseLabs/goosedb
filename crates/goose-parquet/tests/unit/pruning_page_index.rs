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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::ByteRange;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::pruning::page_index::test_utils::*;
use goose_parquet::pruning::page_index::*;
use goose_vector::runtime_filter::Sbbf256;
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::index_reader::decode_column_index;

#[test]
fn sparse_pages_fall_back_before_reading_an_invalid_dictionary() {
    use parquet::file::page_index::offset_index::PageLocation;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type("message root { REQUIRED INT64 key; }").unwrap(),
    ));
    let plan = PageScanPlan {
        rows: std::iter::once(0..1).collect(),
        columns: [(
            0,
            Arc::from([
                IndexedPage {
                    rows: 0..1,
                    bytes: ByteRange::new(10, 4),
                },
                IndexedPage {
                    rows: 1..2,
                    bytes: ByteRange::new(14, 4),
                },
            ]),
        )]
        .into(),
    };
    let offsets = [
        PageLocation {
            offset: 10,
            compressed_page_size: 4,
            first_row_index: 0,
        },
        PageLocation {
            offset: 14,
            compressed_page_size: 4,
            first_row_index: 1,
        },
    ];
    for offset in [-1, 10, 20] {
        let metadata = ColumnChunkMetaData::builder(schema.column(0))
            .set_data_page_offset(10)
            .set_dictionary_page_offset(Some(offset))
            .set_total_compressed_size(16)
            .build()
            .unwrap();
        assert!(indexed_pages(&metadata, &offsets, 2, 32).is_none());
        let column = plan
            .read_column(0, &metadata, 0..2, Some(&[0]), 32, |_| {
                panic!("invalid dictionary offset reached sparse loader")
            })
            .unwrap();
        assert!(column.is_none());
    }
}

#[test]
fn nullable_float_page_bounds_preserve_nan_not_equal_rows() {
    let predicate = EarlyPredicate::Cmp {
        op: BinaryOp::NotEq,
        lit: ScalarValue::Float32(7.0),
    };
    let bounds = (ScalarValue::Float32(7.0), ScalarValue::Float32(7.0));
    for maybe_nan in [None, Some(1)] {
        assert!(page_may_match(
            &predicate,
            false,
            Some(0),
            maybe_nan,
            &DataType::Float32,
            Some(&bounds),
        ));
    }
    assert!(!page_may_match(
        &predicate,
        false,
        Some(0),
        Some(0),
        &DataType::Float32,
        Some(&bounds),
    ));
    assert!(!page_may_match(
        &predicate,
        true,
        None,
        None,
        &DataType::Float32,
        None,
    ));
    assert!(page_may_match(
        &EarlyPredicate::IsNull,
        true,
        None,
        None,
        &DataType::Float32,
        None,
    ));
}

#[test]
fn floating_page_bounds_include_nan_only_if_possible() {
    let bounds = (ScalarValue::Float64(1.0), ScalarValue::Float64(2.0));
    let nan = ScalarValue::Float64(f64::NAN);
    for predicate in [
        EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Float64(f64::INFINITY),
        },
        EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: nan.clone(),
        },
        EarlyPredicate::InSet(vec![nan.clone()]),
        EarlyPredicate::Between {
            low: nan.clone(),
            high: nan.clone(),
        },
    ] {
        for count in [None, Some(0), Some(1)] {
            assert_eq!(
                page_may_match(
                    &predicate,
                    false,
                    Some(0),
                    count,
                    &DataType::Float64,
                    Some(&bounds)
                ),
                count != Some(0)
            );
        }
    }
}

#[test]
fn truncated_nan_counts_do_not_panic_and_reject_unsafe_column_index() {
    let mut raw = Vec::new();
    // Field 1: required list<bool> null_pages = [false, false]
    raw.extend([0x19, 0x22, 0x00, 0x00]);
    // Field 2: required list<binary> min_values = [1.0f32, 2.0f32]
    raw.extend([0x19, 0x28]);
    for v in [1.0f32, 2.0f32] {
        raw.push(4);
        raw.extend(v.to_le_bytes());
    }
    // Field 3: required list<binary> max_values = [1.0f32, 2.0f32]
    raw.extend([0x19, 0x28]);
    for v in [1.0f32, 2.0f32] {
        raw.push(4);
        raw.extend(v.to_le_bytes());
    }
    // Field 4: required BoundaryOrder::UNORDERED (0)
    raw.extend([0x15, 0x00]);
    // Field 8 (delta 4): optional list<i64> nan_counts = [] (truncated length!)
    raw.extend([0x49, 0x06, 0x00]);

    let bad_index =
        decode_column_index(&raw, parquet::basic::Type::FLOAT).expect("valid thrift struct");
    assert_eq!(bad_index.num_pages(), 2);
    assert!(
        bad_index
            .nan_counts()
            .is_some_and(|nc| nc.len() as u64 != bad_index.num_pages())
    );
    assert!(
        bad_index
            .nan_counts()
            .filter(|nc| nc.len() as u64 == bad_index.num_pages())
            .and_then(|nc| nc.get(1).copied())
            .filter(|&c| c >= 0)
            .is_none()
    );
}

#[test]
fn split_blocks_match_parquet_salts_and_block_selection() {
    for count in [1, 2, 3, 17] {
        let mut bytes = vec![0; count * 32];
        let mut standard = Sbbf::new(&bytes);
        let mut filter = Sbbf256::new(&mut bytes).unwrap();
        let hashes = [0, 1, 0x5555_5555_1234_5678, 0x8000_0000_dead_beef, u64::MAX];
        for hash in hashes {
            standard.insert_hash(hash);
            filter.insert(hash);
        }
        let mut expected = Vec::new();
        standard.write_bitset(&mut expected).unwrap();
        assert_eq!(bytes, expected);
        let reader = Sbbf256::new(&expected).unwrap();
        assert!(hashes.into_iter().all(|hash| reader.might_contain(hash)));
        assert!(!reader.might_contain(42));
    }
}

#[test]
fn bloom_filter_pruning_covers_types_signed_zero_nan_cancellation_and_adaptive_bailout() {
    use bytes::Bytes;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_parquet::IoError;
    use goose_parquet::pruning::IndexFile;
    use goose_parquet::pruning::bloom::ADAPTIVE_BAILOUT_PROBES;
    use goose_parquet::pruning::bloom::BloomProbeState;
    use goose_parquet::pruning::bloom::excludes;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::DoubleType;
    use parquet::data_type::FloatType;
    use parquet::data_type::Int32Type;
    use parquet::data_type::Int64Type;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let pq_schema = Arc::new(
        parse_message_type(
            "message m {
                REQUIRED INT32 i32_col;
                REQUIRED INT64 i64_col;
                REQUIRED FLOAT f32_col;
                REQUIRED DOUBLE f64_col;
                REQUIRED BYTE_ARRAY s_col (UTF8);
                REQUIRED BYTE_ARRAY b_col;
                REQUIRED INT32 d_col (DATE);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(32)
            .build(),
    );
    let mut raw_buf = Vec::new();
    {
        let mut w = SerializedFileWriter::new(&mut raw_buf, pq_schema, props).unwrap();
        let mut rg = w.next_row_group().unwrap();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int32Type>()
            .write_batch(&[10, 20], None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<Int64Type>()
            .write_batch(&[1000, 2000], None, None)
            .unwrap();
        c1.close().unwrap();

        // Store +0.0 so probing -0.0 MUST NOT exclude the row group, and NaN never proves absence.
        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<FloatType>()
            .write_batch(&[0.0f32, 3.5f32], None, None)
            .unwrap();
        c2.close().unwrap();

        let mut c3 = rg.next_column().unwrap().unwrap();
        c3.typed::<DoubleType>()
            .write_batch(&[-0.0f64, 7.25f64], None, None)
            .unwrap();
        c3.close().unwrap();

        let mut c4 = rg.next_column().unwrap().unwrap();
        c4.typed::<ByteArrayType>()
            .write_batch(
                &[ByteArray::from("alpha"), ByteArray::from("beta")],
                None,
                None,
            )
            .unwrap();
        c4.close().unwrap();

        let mut c5 = rg.next_column().unwrap().unwrap();
        c5.typed::<ByteArrayType>()
            .write_batch(
                &[
                    ByteArray::from(&b"\x01\x02"[..]),
                    ByteArray::from(&b"\x03\x04"[..]),
                ],
                None,
                None,
            )
            .unwrap();
        c5.close().unwrap();

        let mut c6 = rg.next_column().unwrap().unwrap();
        c6.typed::<Int32Type>()
            .write_batch(&[19_000, 19_001], None, None)
            .unwrap();
        c6.close().unwrap();

        rg.close().unwrap();
        w.close().unwrap();
    }

    let bytes = Bytes::from(raw_buf);
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .unwrap();
    let file_schema = Schema::new(vec![
        Field::new("i32_col", DataType::Int32, false),
        Field::new("i64_col", DataType::Int64, false),
        Field::new("f32_col", DataType::Float32, false),
        Field::new("f64_col", DataType::Float64, false),
        Field::new("s_col", DataType::Utf8, false),
        Field::new("b_col", DataType::Binary, false),
        Field::new("d_col", DataType::Date32, false),
    ]);
    let index_file = IndexFile {
        file_size: bytes.len() as u64,
        metadata: &meta,
        file_schema: &file_schema,
    };
    let leaf_ranges: Vec<std::ops::Range<usize>> = (0..7).map(|i| i..i + 1).collect();
    let loader = |ranges: &[ByteRange]| -> exn::Result<Vec<Bytes>, IoError> {
        Ok(ranges
            .iter()
            .map(|r| bytes.slice(r.start as usize..(r.start as usize + r.len)))
            .collect())
    };

    // 1. Absent values are pruned across all physical/logical scalar types (Eq and InSet <= 64).
    let absent_cases: &[(usize, EarlyPredicate)] = &[
        (
            0,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Int32(999),
            },
        ),
        (
            1,
            EarlyPredicate::InSet(vec![ScalarValue::Int64(8888), ScalarValue::Int64(9999)]),
        ),
        (
            2,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float64(12.5), // exact f32-representable f64 literal coercion
            },
        ),
        (
            3,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float64(99.5),
            },
        ),
        (
            4,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Utf8("gamma".into()),
            },
        ),
        (
            5,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Binary(vec![0xfe, 0xff]),
            },
        ),
        (
            6,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Date32(20_500),
            },
        ),
    ];
    let state = BloomProbeState::for_columns(7);
    for (col_idx, pred) in absent_cases {
        assert!(
            excludes(
                &index_file,
                &leaf_ranges,
                0,
                &[(*col_idx, vec![pred.clone()])],
                loader,
                &state
            )
            .unwrap(),
            "expected Bloom filter to prune col {col_idx} for {pred:?}"
        );
    }
    assert_eq!(state.probes(0), 1);
    assert_eq!(state.pruned(0), 1);
    assert_eq!(state.probes(99), 0);
    assert_eq!(state.pruned(99), 0);

    // 2. Signed-zero equivalence (+0.0 matches -0.0 and vice versa), NaN safety, and oversized
    //    InSet (> 64 elements) must NEVER prune.
    let must_keep_cases: &[(usize, EarlyPredicate)] = &[
        (
            2,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float32(-0.0),
            },
        ),
        (
            3,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float64(0.0),
            },
        ),
        (
            2,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float32(f32::NAN),
            },
        ),
        (
            3,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Float64(f64::NAN),
            },
        ),
        (
            0,
            EarlyPredicate::InSet((1000..1070).map(ScalarValue::Int32).collect()),
        ),
    ];
    for (col_idx, pred) in must_keep_cases {
        let fresh = BloomProbeState::for_columns(7);
        assert!(
            !excludes(
                &index_file,
                &leaf_ranges,
                0,
                &[(*col_idx, vec![pred.clone()])],
                loader,
                &fresh
            )
            .unwrap(),
            "must NOT prune col {col_idx} for {pred:?}"
        );
    }

    // Invalid lists must not even fetch a filter or count against adaptive probing.
    for (root, list) in [
        (
            0,
            vec![ScalarValue::Int32(1), ScalarValue::Null(DataType::Int32)],
        ),
        (
            0,
            vec![ScalarValue::Int32(1), ScalarValue::Utf8("10".into())],
        ),
        (
            3,
            vec![ScalarValue::Float64(1.0), ScalarValue::Float64(f64::NAN)],
        ),
    ] {
        let fresh = BloomProbeState::for_columns(7);
        assert!(
            !excludes(
                &index_file,
                &leaf_ranges,
                0,
                &[(root, vec![EarlyPredicate::InSet(list)])],
                |_| panic!("ineligible Bloom read"),
                &fresh,
            )
            .unwrap()
        );
        assert_eq!(fresh.probes(root), 0);
    }

    // 3. Truncated file_size, non-cancelled I/O errors, and corrupted Bloom payloads keep the row
    //    group (`Ok(false)`), whereas `ErrorCode::Cancelled` propagates immediately.
    let pred_absent = [(
        0usize,
        vec![EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: ScalarValue::Int32(999),
        }],
    )];
    let truncated_file = IndexFile {
        file_size: 4,
        metadata: &meta,
        file_schema: &file_schema,
    };
    assert!(
        !excludes(
            &truncated_file,
            &leaf_ranges,
            0,
            &pred_absent,
            loader,
            &BloomProbeState::for_columns(7),
        )
        .unwrap()
    );
    assert!(
        !excludes(
            &index_file,
            &leaf_ranges,
            0,
            &pred_absent,
            |_| Err(IoError::data_corruption("corrupt bloom region").into()),
            &BloomProbeState::for_columns(7),
        )
        .unwrap()
    );
    let cancel_err = excludes(
        &index_file,
        &leaf_ranges,
        0,
        &pred_absent,
        |_| Err(IoError::new(ErrorCode::Cancelled, "query cancelled").into()),
        &BloomProbeState::for_columns(7),
    )
    .unwrap_err();
    assert_eq!(cancel_err.code, ErrorCode::Cancelled);

    // Without a footer length the decoder requests the header and bitset separately.
    let mut group = meta.row_group(0).clone();
    group.columns_mut()[0] = group
        .column(0)
        .clone()
        .into_builder()
        .set_bloom_filter_length(None)
        .build()
        .unwrap();
    let split = meta
        .clone()
        .into_builder()
        .set_row_groups(vec![group])
        .build();
    let split_file = IndexFile {
        metadata: &split,
        ..index_file
    };
    for (value, absent) in [(10, false), (999, true)] {
        let pred = EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: ScalarValue::Int32(value),
        };
        assert_eq!(
            excludes(
                &split_file,
                &leaf_ranges,
                0,
                &[(0, vec![pred])],
                loader,
                &BloomProbeState::for_columns(7),
            )
            .unwrap(),
            absent
        );
    }

    // 4. Adaptive bailout stops probing a column after ADAPTIVE_BAILOUT_PROBES (16) misses.
    let bailout_state = BloomProbeState::for_columns(7);
    let pred_present = [(
        0usize,
        vec![EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: ScalarValue::Int32(10),
        }],
    )];
    let mut loader_calls = 0usize;
    for _ in 0..(ADAPTIVE_BAILOUT_PROBES + 5) {
        assert!(
            !excludes(
                &index_file,
                &leaf_ranges,
                0,
                &pred_present,
                |ranges| {
                    loader_calls += 1;
                    loader(ranges)
                },
                &bailout_state,
            )
            .unwrap()
        );
    }
    assert_eq!(bailout_state.probes(0), ADAPTIVE_BAILOUT_PROBES);
    assert_eq!(bailout_state.pruned(0), 0);
    assert_eq!(loader_calls, ADAPTIVE_BAILOUT_PROBES);
}
