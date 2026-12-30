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

//! Columns whose stored value differs from their SQL value: scaled timestamps and times, INT96,
//! FLOAT16 and UUID. Every page encoding must give the same rows.

use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_parquet::ColumnChunkSlice;
use goose_parquet::ParquetReadOptions;
use goose_parquet::ParquetReader;
use goose_parquet::decoder::fallback::decode_fallback_payload_column;
use goose_parquet::decoder::fallback::open_slice_column_reader;
use parquet::basic::Encoding;
use parquet::data_type::ByteArray;
use parquet::data_type::DataType as ParquetType;
use parquet::data_type::FixedLenByteArray;
use parquet::data_type::FixedLenByteArrayType;
use parquet::data_type::Int32Type;
use parquet::data_type::Int64Type;
use parquet::data_type::Int96;
use parquet::data_type::Int96Type;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

const DAY_MICROS: i64 = 86_400_000_000;

fn write<T: ParquetType>(kind: &str, rows: &[Option<T::T>], encoding: Option<Encoding>) -> Bytes {
    let required = rows.iter().all(Option::is_some);
    let repetition = if required { "REQUIRED" } else { "OPTIONAL" };
    let (storage, annotation) = kind.split_once(' ').unwrap_or((kind, ""));
    let schema = format!("message m {{ {repetition} {storage} x {annotation}; }}");
    let schema = Arc::new(parse_message_type(&schema).unwrap());
    let properties = WriterProperties::builder().set_data_page_row_count_limit(37);
    let properties = match encoding {
        Some(encoding) => properties
            .set_dictionary_enabled(false)
            .set_encoding(encoding),
        None => properties.set_dictionary_enabled(true),
    };
    let mut out = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut out, schema, Arc::new(properties.build())).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let values: Vec<_> = rows.iter().flatten().cloned().collect();
    let levels: Vec<i16> = rows.iter().map(|row| row.is_some().into()).collect();
    column
        .typed::<T>()
        .write_batch(&values, (!required).then_some(&levels), None)
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    Bytes::from(out)
}

/// Rows of the only column, read by the scan path and by the page-level fallback.
fn read(file: &Bytes, dt: &DataType, rows: usize) -> [Result<Vec<ScalarValue>, ErrorCode>; 2] {
    let scan = ParquetReader::from_bytes(file.clone())
        .unwrap()
        .read(&ParquetReadOptions::default())
        .map_err(|error| error.code)
        .map(|batches| {
            let cells = batches
                .iter()
                .flat_map(|batch| (0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
            cells.collect()
        });
    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let group = reader.metadata().row_group(0);
    let (start, len) = group.column(0).byte_range();
    let chunk = ColumnChunkSlice::from_bytes(
        file.slice(start as usize..(start + len) as usize),
        start,
        file.len() as u64,
    );
    let pages = open_slice_column_reader(group, 0, chunk).unwrap();
    let descriptor = group.column(0).column_descr();
    let fallback = decode_fallback_payload_column(pages, descriptor, dt, 0, rows, None)
        .map_err(|error| error.code)
        .map(|vector| {
            (0..vector.len())
                .map(|row| vector.get_scalar(row))
                .collect()
        });
    [scan, fallback]
}

fn check<T: ParquetType>(
    kind: &str,
    encodings: &[Option<Encoding>],
    dt: DataType,
    values: &[(T::T, ScalarValue)],
    invalid: &[T::T],
) {
    for encoding in encodings {
        // Without nulls, with some, and with a page of nothing else.
        for nulls in [0, 3, 1] {
            let row = |i: usize| match nulls {
                0 => Some(i % values.len()),
                1 => None,
                n => (i % n != 1).then_some(i % values.len()),
            };
            let stored: Vec<_> = (0..100)
                .map(|i| row(i).map(|v| values[v].0.clone()))
                .collect();
            let expected: Vec<_> = (0..100)
                .map(|i| row(i).map_or(ScalarValue::Null(dt.clone()), |v| values[v].1.clone()))
                .collect();
            let file = write::<T>(kind, &stored, *encoding);
            for actual in read(&file, &dt, stored.len()) {
                assert_eq!(
                    actual.as_ref(),
                    Ok(&expected),
                    "{kind} {encoding:?} {nulls}"
                );
            }
        }
        for bad in invalid {
            for stored in [vec![Some(bad.clone())], vec![None, Some(bad.clone())]] {
                let file = write::<T>(kind, &stored, *encoding);
                for actual in read(&file, &dt, stored.len()) {
                    assert!(
                        matches!(actual, Err(ErrorCode::DataCorruption | ErrorCode::Overflow)),
                        "{kind} {encoding:?} {bad:?} gave {actual:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn scaled_integers_convert_exactly_or_fail() {
    let encodings = [
        Some(Encoding::PLAIN),
        Some(Encoding::DELTA_BINARY_PACKED),
        None,
    ];
    let timestamps = |pairs: &[(i64, i64)]| -> Vec<_> {
        pairs
            .iter()
            .map(|&(v, us)| (v, ScalarValue::TimestampMicros(us)))
            .collect()
    };
    let times = |pairs: &[(i64, i64)]| -> Vec<_> {
        pairs
            .iter()
            .map(|&(v, us)| (v, ScalarValue::Int64(us)))
            .collect()
    };
    let last_milli = i64::MAX / 1000;
    check::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &encodings,
        DataType::TimestampMicros,
        &timestamps(&[
            (0, 0),
            (-1, -1000),
            (1_700_000_000_123, 1_700_000_000_123_000),
            (last_milli, last_milli * 1000),
            (-last_milli, -last_milli * 1000),
        ]),
        &[last_milli + 1, i64::MIN],
    );
    check::<Int64Type>(
        "INT64 (TIMESTAMP(NANOS,false))",
        &encodings,
        DataType::TimestampMicros,
        // Nanoseconds before the epoch round toward the past, like those after it.
        &timestamps(&[
            (0, 0),
            (999, 0),
            (1000, 1),
            (-1, -1),
            (-1000, -1),
            (-1001, -2),
        ]),
        &[],
    );
    check::<Int64Type>(
        "INT64 (TIME(MICROS,true))",
        &encodings,
        DataType::Int64,
        &times(&[(0, 0), (1, 1), (DAY_MICROS - 1, DAY_MICROS - 1)]),
        &[-1, DAY_MICROS],
    );
    check::<Int64Type>(
        "INT64 (TIME(NANOS,true))",
        &encodings,
        DataType::Int64,
        &times(&[(0, 0), (1999, 1), (DAY_MICROS * 1000 - 1, DAY_MICROS - 1)]),
        &[-1, DAY_MICROS * 1000],
    );
    check::<Int32Type>(
        "INT32 (TIME(MILLIS,true))",
        &encodings,
        DataType::Int64,
        &[
            (0, ScalarValue::Int64(0)),
            (86_399_999, ScalarValue::Int64(DAY_MICROS - 1000)),
        ],
        &[-1, 86_400_000],
    );
}

fn int96(julian_day: u32, nanos: u64) -> Int96 {
    let mut value = Int96::new();
    value.set_data(nanos as u32, (nanos >> 32) as u32, julian_day);
    value
}

const EPOCH_JULIAN_DAY: u32 = 2_440_588;

#[test]
fn int96_timestamps_convert_exactly_or_fail() {
    let micros = ScalarValue::TimestampMicros;
    check::<Int96Type>(
        "INT96",
        &[Some(Encoding::PLAIN), None],
        DataType::TimestampMicros,
        &[
            (int96(EPOCH_JULIAN_DAY, 0), micros(0)),
            (int96(EPOCH_JULIAN_DAY, 1_999), micros(1)),
            (int96(EPOCH_JULIAN_DAY - 1, 1_000), micros(1 - DAY_MICROS)),
            (
                int96(EPOCH_JULIAN_DAY + 19_000, 0),
                micros(19_000 * DAY_MICROS),
            ),
        ],
        &[
            int96(EPOCH_JULIAN_DAY, DAY_MICROS as u64 * 1000),
            int96(EPOCH_JULIAN_DAY, u64::MAX),
        ],
    );
}

#[test]
fn fixed_width_bytes_convert_to_floats_and_uuid_text() {
    let fixed = |bytes: &[u8]| FixedLenByteArray::from(ByteArray::from(bytes.to_vec()));
    let encodings = [
        Some(Encoding::PLAIN),
        Some(Encoding::BYTE_STREAM_SPLIT),
        Some(Encoding::DELTA_BYTE_ARRAY),
        None,
    ];
    let half = |bits: u16, value: f32| (fixed(&bits.to_le_bytes()), ScalarValue::Float32(value));
    check::<FixedLenByteArrayType>(
        "FIXED_LEN_BYTE_ARRAY(2) (FLOAT16)",
        &encodings,
        DataType::Float32,
        &[
            half(0x3c00, 1.0),
            half(0xc100, -2.5),
            half(0x7bff, 65_504.0),
            half(0x0001, 2.0f32.powi(-24)),
            half(0x7c00, f32::INFINITY),
            half(0x7e00, f32::NAN),
        ],
        &[],
    );
    // Bitwise sign/NaN payload check: ScalarValue equality folds -0.0 == +0.0 and NaN == NaN.
    let bit_cases: &[(u16, u32)] = &[
        (0x0000, 0x0000_0000),
        (0x8000, 0x8000_0000),
        (0x7e01, 0x7fc0_2000),
        (0xfe00, 0xffc0_0000),
    ];
    let bit_stored: Vec<_> = bit_cases
        .iter()
        .map(|&(bits, _)| Some(fixed(&bits.to_le_bytes())))
        .collect();
    for encoding in encodings {
        let file = write::<FixedLenByteArrayType>(
            "FIXED_LEN_BYTE_ARRAY(2) (FLOAT16)",
            &bit_stored,
            encoding,
        );
        for actual in read(&file, &DataType::Float32, bit_stored.len()) {
            let bits: Vec<u32> = actual
                .unwrap()
                .into_iter()
                .map(|cell| match cell {
                    ScalarValue::Float32(v) => v.to_bits(),
                    other => panic!("expected Float32, got {other:?}"),
                })
                .collect();
            let expected_bits: Vec<u32> = bit_cases.iter().map(|&(_, b)| b).collect();
            assert_eq!(bits, expected_bits, "FLOAT16 bit pattern {encoding:?}");
        }
    }
    check::<FixedLenByteArrayType>(
        "FIXED_LEN_BYTE_ARRAY(16) (UUID)",
        &encodings,
        DataType::Utf8,
        &[
            (
                fixed(&[0; 16]),
                "00000000-0000-0000-0000-000000000000".into(),
            ),
            (
                fixed(&std::array::from_fn::<u8, 16, _>(|i| 0xf0 - i as u8)),
                "f0efeeed-eceb-eae9-e8e7-e6e5e4e3e2e1".into(),
            ),
        ],
        &[],
    );
}

#[test]
fn nested_int96_validation_and_scalar_stats_follow_selected_rows_and_leaves() {
    let schema = parse_message_type(
        "message m {
        REQUIRED GROUP s { OPTIONAL INT96 t; REQUIRED INT32 other; }
        REQUIRED INT32 id;
    }",
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let stamps = [int96(0, 0), int96(EPOCH_JULIAN_DAY, 0), int96(0, 0)];
    column
        .typed::<Int96Type>()
        .write_batch(&stamps, Some(&[1, 0, 1, 1]), None)
        .unwrap();
    column.close().unwrap();
    for values in [[42; 4], [0, 1, 2, 3]] {
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int32Type>()
            .write_batch(&values, None, None)
            .unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.close().unwrap();

    let reader = ParquetReader::from_bytes(Bytes::from(bytes)).unwrap();
    let meta = reader.metadata();
    let rg = meta.row_group(0);
    for stats in [
        goose_parquet::metadata::extract_rg_stats(rg, reader.schema()),
        goose_parquet::metadata::extract_rg_stats_with_metadata(
            rg,
            meta.file_metadata(),
            reader.schema(),
        ),
    ] {
        assert!(stats[0].is_none());
        assert_eq!(stats[1].as_ref().unwrap().min, Some(ScalarValue::Int32(0)));
    }
    let read = |id| {
        reader.read(&ParquetReadOptions {
            filters: vec![col("id").eq(lit(id))],
            ..Default::default()
        })
    };
    for id in [1i32, 2] {
        assert_eq!(read(id).unwrap()[0].active_rows(), 1);
    }
    for id in [0, 3] {
        assert_eq!(read(id).unwrap_err().code, ErrorCode::Overflow);
    }
}

/// A nested column sends the row group through the Arrow decoder, which reads INT96 itself.
#[test]
fn selected_int96_rows_line_up_with_nested_columns() {
    let schema = "message m {
        REQUIRED INT32 id;
        OPTIONAL INT96 t;
        REQUIRED GROUP s { REQUIRED INT32 marked; }
        REQUIRED INT32 marked;
    }";
    let schema = Arc::new(parse_message_type(schema).unwrap());
    let is_null = |id: i32| id % 5 == 2;
    // Runs of one row, longer runs, and a run at each end.
    fn is_marked(id: i32) -> bool {
        id % 11 == 4 || id < 3 || (50..60).contains(&id) || id > 190
    }
    for nullable in [true, false] {
        let mut out = Vec::new();
        let properties = Arc::new(WriterProperties::builder().build());
        let mut writer = SerializedFileWriter::new(&mut out, schema.clone(), properties).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let ids: Vec<i32> = (0..200).collect();
        let marks: Vec<i32> = ids.iter().map(|&id| is_marked(id).into()).collect();
        let kept = |id: i32| !nullable || !is_null(id);
        let stamps: Vec<_> = ids
            .iter()
            .filter(|&&id| kept(id))
            .map(|&id| int96(EPOCH_JULIAN_DAY + id as u32, 0))
            .collect();
        let levels: Vec<i16> = ids.iter().map(|&id| kept(id).into()).collect();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int32Type>()
            .write_batch(&ids, None, None)
            .unwrap();
        column.close().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int96Type>()
            .write_batch(&stamps, Some(&levels), None)
            .unwrap();
        column.close().unwrap();
        for _ in 0..2 {
            let mut column = group.next_column().unwrap().unwrap();
            column
                .typed::<Int32Type>()
                .write_batch(&marks, None, None)
                .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();

        let reader = ParquetReader::from_bytes(Bytes::from(out)).unwrap();
        type Keep = fn(i32) -> bool;
        let wanted: [(goose_ir::Expr, Keep); 3] = [
            (col("id").gte(lit(0i32)), |_| true),
            (col("marked").eq(lit(1i32)), is_marked),
            (col("id").gt(lit(100i32)), |id| id > 100),
        ];
        for (filter, keep) in wanted {
            for batch_size in [7, 1024] {
                let options = ParquetReadOptions {
                    filters: vec![filter.clone()],
                    batch_size,
                    ..Default::default()
                };
                let mut rows = Vec::new();
                for batch in reader.read(&options).unwrap() {
                    let active = batch.selection.clone();
                    for row in 0..batch.num_rows {
                        if active.as_ref().is_none_or(|active| active.is_selected(row)) {
                            rows.push((
                                batch.column(0).get_scalar(row),
                                batch.column(1).get_scalar(row),
                            ));
                        }
                    }
                }
                let expected: Vec<_> = ids
                    .iter()
                    .filter(|&&id| keep(id))
                    .map(|&id| {
                        let stamp = if kept(id) {
                            ScalarValue::TimestampMicros(i64::from(id) * DAY_MICROS)
                        } else {
                            ScalarValue::Null(DataType::TimestampMicros)
                        };
                        (ScalarValue::Int32(id), stamp)
                    })
                    .collect();
                assert_eq!(rows, expected, "{filter:?} {batch_size} {nullable}");
            }
        }
    }
}

#[test]
fn converted_decoders_reject_mismatched_target_types() {
    use goose_parquet::decoder::test_utils::rle_bitpack::decode_plain_values;

    let file = write::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &[Some(1)],
        Some(Encoding::PLAIN),
    );
    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let group = reader.metadata().row_group(0);
    let col_meta = group.column(0);
    let (start, len) = col_meta.byte_range();
    let slice = ColumnChunkSlice::from_bytes(
        file.slice(start as usize..(start + len) as usize),
        start,
        file.len() as u64,
    );

    // PLAIN fast path must reject decoding TIMESTAMP_MILLIS as Int64 (would scale pos by 1000x).
    let raw = 1i64.to_le_bytes();
    let err = decode_plain_values(&raw, 1, &DataType::Int64, col_meta).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption, "{err}");

    // Fallback path must equally reject decoding TIMESTAMP_MILLIS as Int64 or Null.
    for wrong_dt in [DataType::Int64, DataType::Null] {
        let pages = open_slice_column_reader(group, 0, slice.clone()).unwrap();
        let err =
            decode_fallback_payload_column(pages, col_meta.column_descr(), &wrong_dt, 0, 1, None)
                .unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "{wrong_dt}: {err}");
    }
}

#[test]
fn converted_decoders_honor_eval_memory_admission() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::VectorError;
    use goose_vector::eval_memory::EvalMemoryScope;
    use goose_vector::eval_memory::EvalMemoryTracker;

    struct ZeroBudget;
    impl EvalMemoryTracker for ZeroBudget {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
            if bytes > 0 {
                exn::bail!(VectorError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "zero eval budget",
                ));
            }
            Ok(())
        }
        fn release(&self, _bytes: usize) {}
    }

    struct TrackingBudget(AtomicUsize);
    impl EvalMemoryTracker for TrackingBudget {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
            self.0.fetch_add(bytes, Ordering::Relaxed);
            Ok(())
        }
        fn release(&self, bytes: usize) {
            self.0.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    let ts_file = write::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &[Some(1)],
        Some(Encoding::PLAIN),
    );
    let ts_all_null = write::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &[None, None, None],
        Some(Encoding::PLAIN),
    );
    let uuid_file = write::<FixedLenByteArrayType>(
        "FIXED_LEN_BYTE_ARRAY(16) (UUID)",
        &[Some(FixedLenByteArray::from(vec![0x11; 16]))],
        Some(Encoding::PLAIN),
    );
    let uuid_all_null = write::<FixedLenByteArrayType>(
        "FIXED_LEN_BYTE_ARRAY(16) (UUID)",
        &[None, None, None],
        Some(Encoding::PLAIN),
    );

    {
        let _scope = EvalMemoryScope::enter(Arc::new(ZeroBudget));
        for (file, dt, rows) in [
            (ts_file, DataType::TimestampMicros, 1),
            (ts_all_null, DataType::TimestampMicros, 3),
            (uuid_file, DataType::Utf8, 1),
            (uuid_all_null, DataType::Utf8, 3),
        ] {
            for outcome in read(&file, &dt, rows) {
                assert_eq!(outcome, Err(ErrorCode::MemoryLimitExceeded), "{dt} {rows}");
            }
        }
    }

    // Mixed nullable pages charge the exact final output size once on both PLAIN and fallback
    // (zero dense-buffer double-charging): 3 * 8 + 8 = 32 B for TIMESTAMP_MILLIS and
    // 3 * 16 + 2 * 36 + 8 = 128 B for UUID.
    let ts_mixed = write::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &[Some(1), None, Some(2)],
        Some(Encoding::PLAIN),
    );
    let uuid_mixed = write::<FixedLenByteArrayType>(
        "FIXED_LEN_BYTE_ARRAY(16) (UUID)",
        &[
            Some(FixedLenByteArray::from(vec![0x11; 16])),
            None,
            Some(FixedLenByteArray::from(vec![0x22; 16])),
        ],
        Some(Encoding::PLAIN),
    );
    for (file, dt, expected_bytes) in [
        (ts_mixed, DataType::TimestampMicros, 32usize),
        (uuid_mixed, DataType::Utf8, 128usize),
    ] {
        // Test PLAIN scan path in an isolated scope.
        let tracker = Arc::new(TrackingBudget(AtomicUsize::new(0)));
        {
            let _scope = EvalMemoryScope::enter(tracker.clone());
            let batches = ParquetReader::from_bytes(file.clone())
                .unwrap()
                .read(&ParquetReadOptions::default())
                .unwrap();
            assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 3);
            assert_eq!(
                goose_vector::eval_memory::held_bytes(),
                expected_bytes,
                "PLAIN {dt}"
            );
        }
        assert_eq!(tracker.0.load(Ordering::Relaxed), 0);

        // Test fallback path in an isolated scope.
        let tracker = Arc::new(TrackingBudget(AtomicUsize::new(0)));
        {
            let reader = SerializedFileReader::new(file.clone()).unwrap();
            let group = reader.metadata().row_group(0);
            let (start, len) = group.column(0).byte_range();
            let chunk = ColumnChunkSlice::from_bytes(
                file.slice(start as usize..(start + len) as usize),
                start,
                file.len() as u64,
            );
            let pages = open_slice_column_reader(group, 0, chunk).unwrap();
            let descriptor = group.column(0).column_descr();
            let _scope = EvalMemoryScope::enter(tracker.clone());
            let vector =
                decode_fallback_payload_column(pages, descriptor, &dt, 0, 3, None).unwrap();
            assert_eq!(vector.len(), 3);
            assert_eq!(
                goose_vector::eval_memory::held_bytes(),
                expected_bytes,
                "fallback {dt}"
            );
        }
        assert_eq!(tracker.0.load(Ordering::Relaxed), 0);
    }

    // Mid-page overflow must automatically release converted-buffer scratch quota.
    let overflow_file = write::<Int64Type>(
        "INT64 (TIMESTAMP(MILLIS,true))",
        &[Some(1), Some(i64::MAX)],
        Some(Encoding::PLAIN),
    );
    let tracker = Arc::new(TrackingBudget(AtomicUsize::new(0)));
    {
        let _scope = EvalMemoryScope::enter(tracker.clone());
        for outcome in read(&overflow_file, &DataType::TimestampMicros, 2) {
            assert_eq!(outcome, Err(ErrorCode::Overflow));
        }
        assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
    }
    assert_eq!(tracker.0.load(Ordering::Relaxed), 0);
}
