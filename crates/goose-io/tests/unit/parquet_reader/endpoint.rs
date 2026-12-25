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

//! Column endpoints proven from Parquet footers.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampMillisecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_array::UInt32Array;
use arrow_array::UInt64Array;
use arrow_schema::DataType as ArrowType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use goose_io::error::IoError;
use goose_io::parquet_reader::ParquetTableSource;
use goose_io::table_source::TableSource;
use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::ColumnEndpoints;
use parquet::arrow::ArrowWriter;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::metadata::ParquetMetaDataWriter;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use parquet::file::statistics::ValueStatistics;

/// Writes one row group per entry of `groups`.
fn write_groups(path: &Path, groups: &[Vec<(&str, ArrayRef)>], props: WriterProperties) {
    let fields: Vec<_> = groups[0]
        .iter()
        .map(|(name, array)| ArrowField::new(*name, array.data_type().clone(), true))
        .collect();
    let schema = Arc::new(ArrowSchema::new(fields));
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
    for columns in groups {
        let arrays = columns.iter().map(|(_, a)| Arc::clone(a)).collect();
        writer
            .write(&RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap())
            .unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

fn default_props() -> WriterProperties {
    WriterProperties::builder().build()
}

fn ints(values: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn endpoints(table: &ParquetTableSource, column: &str) -> Option<ColumnEndpoints> {
    table
        .exact_column_endpoints(column, &|| Ok(()), &mut |_| true)
        .unwrap()
}

fn range(min: ScalarValue, max: ScalarValue) -> Option<ColumnEndpoints> {
    Some(ColumnEndpoints::Range { min, max })
}

fn int_range(min: i64, max: i64) -> Option<ColumnEndpoints> {
    range(ScalarValue::Int64(min), ScalarValue::Int64(max))
}

/// Replaces the statistics of every chunk in the footer, keeping the data pages.
fn rewrite_statistics(path: &Path, edit: impl Fn(usize, &Statistics) -> Statistics) {
    let bytes = bytes::Bytes::from(std::fs::read(path).unwrap());
    let end = bytes.len();
    let metadata_len = u32::from_le_bytes(bytes[end - 8..end - 4].try_into().unwrap()) as usize;
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .unwrap();
    let groups = metadata
        .row_groups()
        .iter()
        .enumerate()
        .map(|(i, group)| {
            let columns = group
                .columns()
                .iter()
                .map(|chunk| {
                    let stats = edit(i, chunk.statistics().unwrap());
                    let builder = chunk.clone().into_builder();
                    builder.set_statistics(stats).build().unwrap()
                })
                .collect();
            let builder = group.clone().into_builder();
            builder.set_column_metadata(columns).build().unwrap()
        })
        .collect();
    let metadata = metadata.into_builder().set_row_groups(groups).build();
    let mut file = bytes[..end - 8 - metadata_len].to_vec();
    ParquetMetaDataWriter::new(&mut file, &metadata)
        .finish()
        .unwrap();
    std::fs::write(path, file).unwrap();
}

/// Bounds `[min, max]` over a chunk without NULLs, with the given exactness flags.
fn int_bounds(min: i64, max: i64, exact: [bool; 2]) -> Statistics {
    Statistics::Int64(
        ValueStatistics::new(Some(min), Some(max), None, Some(0), false)
            .with_min_is_exact(exact[0])
            .with_max_is_exact(exact[1]),
    )
}

#[test]
fn parquet_endpoints_cover_every_row_group_of_every_file() {
    let dir = temp_dir();
    let first = dir.join("a.parquet");
    write_groups(
        &first,
        &[
            vec![
                ("seq", ints(&[Some(5), Some(9), None])),
                ("sparse", ints(&[None, None, None])),
                ("dead", ints(&[None, None, None])),
            ],
            vec![
                ("seq", ints(&[Some(i64::MIN), Some(0), Some(3)])),
                ("sparse", ints(&[Some(-4), None, Some(12)])),
                ("dead", ints(&[None, None, None])),
            ],
        ],
        default_props(),
    );
    let second = dir.join("b.parquet");
    write_groups(
        &second,
        &[vec![
            ("seq", ints(&[Some(i64::MAX), Some(7), Some(1)])),
            ("sparse", ints(&[None, None, None])),
            ("dead", ints(&[None, None, None])),
        ]],
        default_props(),
    );
    // The third file lacks `sparse` and `dead`; alignment reads them as NULL.
    let third = dir.join("c.parquet");
    write_groups(
        &third,
        &[vec![("seq", ints(&[Some(2), Some(2), Some(2)]))]],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![first, second, third]).unwrap();
    assert_eq!(endpoints(&table, "seq"), int_range(i64::MIN, i64::MAX));
    assert_eq!(endpoints(&table, "sparse"), int_range(-4, 12));
    assert_eq!(endpoints(&table, "dead"), Some(ColumnEndpoints::NoValue));
    assert_eq!(endpoints(&table, "absent"), None);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_decode_dates_and_timestamps() {
    let dir = temp_dir();
    let path = dir.join("time.parquet");
    let group = |days: [i32; 2], millis: [i64; 2]| {
        let micros = millis.map(|v| v * 1_000);
        let nanos = micros.map(|v| v * 1_000 + 999);
        vec![
            (
                "day",
                Arc::new(Date32Array::from(days.to_vec())) as ArrayRef,
            ),
            (
                "ms",
                Arc::new(TimestampMillisecondArray::from(millis.to_vec())) as ArrayRef,
            ),
            (
                "us",
                Arc::new(TimestampMicrosecondArray::from(micros.to_vec())) as ArrayRef,
            ),
            (
                "ns",
                Arc::new(TimestampNanosecondArray::from(nanos.to_vec())) as ArrayRef,
            ),
        ]
    };
    write_groups(
        &path,
        &[
            group([-719_162, 3], [-5, 40]),
            group([20_000, 0], [7, 1_000]),
        ],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(
        endpoints(&table, "day"),
        range(ScalarValue::Date32(-719_162), ScalarValue::Date32(20_000))
    );
    let micros = range(
        ScalarValue::TimestampMicros(-5_000),
        ScalarValue::TimestampMicros(1_000_000),
    );
    assert_eq!(endpoints(&table, "ms"), micros);
    assert_eq!(endpoints(&table, "us"), micros);
    // Nanoseconds floor to microseconds, which preserves both endpoints.
    assert_eq!(endpoints(&table, "ns"), micros);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_order_unsigned_integers_above_the_signed_range() {
    let dir = temp_dir();
    let path = dir.join("unsigned.parquet");
    let group = |narrow: [u32; 2], wide: [u64; 2]| {
        vec![
            (
                "narrow",
                Arc::new(UInt32Array::from(narrow.to_vec())) as ArrayRef,
            ),
            (
                "wide",
                Arc::new(UInt64Array::from(wide.to_vec())) as ArrayRef,
            ),
        ]
    };
    let high = 1_u64 << 63;
    write_groups(
        &path,
        &[
            group([3_000_000_000, 5], [high + 1, 7]),
            group([u32::MAX, 1 << 31], [u64::MAX, high]),
            group([40, 2], [1, high - 1]),
        ],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(
        endpoints(&table, "narrow"),
        range(ScalarValue::UInt32(2), ScalarValue::UInt32(u32::MAX))
    );
    assert_eq!(
        endpoints(&table, "wide"),
        range(ScalarValue::UInt64(1), ScalarValue::UInt64(u64::MAX))
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_decode_decimals_of_every_storage() {
    let dir = temp_dir();
    let path = dir.join("decimal.parquet");
    // Precision selects INT32, INT64 or FIXED_LEN_BYTE_ARRAY storage.
    let columns = [
        ("d9", 9, 999_999_999),
        ("d18", 18, 10_i128.pow(18) - 1),
        ("d38", 38, 10_i128.pow(38) - 1),
    ];
    let group = |sign: i128| {
        columns
            .iter()
            .map(|&(name, precision, top)| {
                let values = vec![sign * top, sign * 7, -sign * 3];
                let array = Decimal128Array::from(values)
                    .with_precision_and_scale(precision, 2)
                    .unwrap();
                (name, Arc::new(array) as ArrayRef)
            })
            .collect::<Vec<_>>()
    };
    write_groups(&path, &[group(1), group(-1)], default_props());
    let file = std::fs::File::open(&path).unwrap();
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .unwrap();
    let physical: Vec<_> = metadata
        .row_group(0)
        .columns()
        .iter()
        .map(|c| c.column_type())
        .collect();
    assert_eq!(
        physical,
        [
            PhysicalType::INT32,
            PhysicalType::INT64,
            PhysicalType::FIXED_LEN_BYTE_ARRAY
        ]
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    for (name, precision, top) in columns {
        let decimal = |v| goose_ir::decimal::checked(v, precision, 2).unwrap();
        assert_eq!(
            endpoints(&table, name),
            range(decimal(-top), decimal(top)),
            "{name}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_require_bounds_flagged_exact_in_the_footer() {
    let dir = temp_dir();
    let path = dir.join("loose.parquet");
    let write = || {
        write_groups(
            &path,
            &[vec![("seq", ints(&[Some(2), Some(3)]))]],
            default_props(),
        );
    };
    write();
    assert_eq!(
        endpoints(
            &ParquetTableSource::open("t", vec![path.clone()]).unwrap(),
            "seq"
        ),
        int_range(2, 3)
    );
    // Loose bounds that enclose the values without occurring in the column.
    let cases = [
        (int_bounds(1, 3, [false, true]), None),
        (int_bounds(2, 4, [true, false]), None),
        (int_bounds(1, 4, [false, false]), None),
        (int_bounds(2, 3, [true, true]), int_range(2, 3)),
    ];
    for (stats, expected) in cases {
        write();
        rewrite_statistics(&path, |_, _| stats.clone());
        let table = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
        assert_eq!(endpoints(&table, "seq"), expected, "{stats:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_accept_equal_inexact_bounds_over_a_non_null_value() {
    let dir = temp_dir();
    let path = dir.join("single.parquet");
    write_groups(
        &path,
        &[
            vec![("seq", ints(&[Some(2), Some(2), None]))],
            vec![("seq", ints(&[Some(5), Some(9)]))],
        ],
        default_props(),
    );
    // Equal bounds enclose exactly one value, which a non-NULL row must hold.
    rewrite_statistics(&path, |group, stats| match group {
        0 => Statistics::Int64(
            ValueStatistics::new(Some(2), Some(2), None, Some(1), false)
                .with_min_is_exact(false)
                .with_max_is_exact(false),
        ),
        _ => stats.clone(),
    });
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(endpoints(&table, "seq"), int_range(2, 9));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_of_empty_files_prove_no_value() {
    let dir = temp_dir();
    let path = dir.join("empty.parquet");
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "seq",
        ArrowType::Int64,
        true,
    )]));
    ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
        .unwrap()
        .close()
        .unwrap();
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(endpoints(&table, "seq"), Some(ColumnEndpoints::NoValue));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_report_unsupported_columns_of_empty_files() {
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = temp_dir();
    let bson = dir.join("bson.parquet");
    let schema = parse_message_type("message t { OPTIONAL BYTE_ARRAY s (BSON); }").unwrap();
    let file = std::fs::File::create(&bson).unwrap();
    SerializedFileWriter::new(file, Arc::new(schema), Arc::new(default_props()))
        .unwrap()
        .close()
        .unwrap();
    let text = dir.join("text.parquet");
    let strings = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
    write_groups(&text, &[vec![("s", strings)]], default_props());

    let table = ParquetTableSource::open("t", vec![bson, text]).unwrap();
    let scan = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 32))
        .unwrap_err();
    assert_eq!(scan.code, ErrorCode::DataCorruption);
    let error = table
        .exact_column_endpoints("s", &|| Ok(()), &mut |_| true)
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::DataCorruption);
    std::fs::remove_dir_all(dir).unwrap();
}

/// An interrupt that cancels at its `stop_at`-th check and counts its checks.
struct StopAt {
    stop_at: usize,
    calls: AtomicUsize,
}

impl StopAt {
    fn new(stop_at: usize) -> Self {
        Self {
            stop_at,
            calls: AtomicUsize::new(0),
        }
    }

    fn check(&self) -> exn::Result<(), IoError> {
        if self.calls.fetch_add(1, Ordering::Relaxed) + 1 == self.stop_at {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "stop"));
        }
        Ok(())
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

#[test]
fn parquet_endpoints_check_for_interrupts_until_the_proof_is_complete() {
    let dir = temp_dir();
    let path = dir.join("seq.parquet");
    write_groups(
        &path,
        &[vec![("seq", ints(&[Some(1), Some(2)]))]],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    // One check per file and a last one before the proof is returned.
    for stop_at in 1..=2 {
        let stop = StopAt::new(stop_at);
        let error = table
            .exact_column_endpoints("seq", &|| stop.check(), &mut |_| true)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled);
        assert_eq!(stop.calls(), stop_at);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_stop_while_loading_deferred_footers() {
    use goose_io::test_utils::stage_scan::ParquetStageFile;
    use goose_io::test_utils::stage_scan::ParquetStageScan;
    use goose_io::test_utils::stage_scan::WireSchema;

    const FILES: i64 = 3;
    let dir = temp_dir();
    let files: Vec<_> = (0..FILES)
        .map(|file| {
            let path = dir.join(format!("part-{file}.parquet"));
            let group = |v: i64| vec![("seq", ints(&[Some(v), Some(v + 1)]))];
            write_groups(
                &path,
                &[group(file * 10), group(file * 10 + 5)],
                default_props(),
            );
            let len = std::fs::metadata(&path).unwrap().len();
            (path.to_string_lossy().into_owned(), len)
        })
        .collect();
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "seq",
        goose_ir::DataType::Int64,
        true,
    )]);
    let open = || {
        let scan = ParquetStageScan {
            hidden_virtual_cols: 0,
            physical_schema: WireSchema::from(&schema),
            hive_fields: vec![],
            files: files
                .iter()
                .map(|(key, len)| ParquetStageFile {
                    key: key.clone(),
                    hive_values: vec![],
                    file_size: Some(*len),
                    file_rows: Some(4),
                    footer_blob_idx: None,
                })
                .collect(),
            // Skip the local descriptor cache so every footer stays deferred.
            pre_pruned_files: 1,
            fallback_rows_per_file: 0,
            fallback_bytes_per_file: 0,
        };
        ParquetTableSource::from_stage_scan("t", scan, &[], Default::default()).unwrap()
    };
    let unchecked = StopAt::new(0);
    let table = open();
    let proof = table.exact_column_endpoints("seq", &|| unchecked.check(), &mut |_| true);
    assert_eq!(proof.unwrap(), int_range(0, 26));
    // One check before loading; per file one before opening it and one per row group
    // while decoding its footer flags; then one per file of the proof and a last one.
    let loading = 1 + FILES as usize * 3;
    assert_eq!(unchecked.calls(), loading + FILES as usize + 1);
    for stop_at in 1..=unchecked.calls() {
        let table = open();
        let stop = StopAt::new(stop_at);
        let error = table
            .exact_column_endpoints("seq", &|| stop.check(), &mut |_| true)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled);
        assert_eq!(stop.calls(), stop_at);
        // Cancelled while loading, no deferred footer was kept.
        if stop_at <= loading {
            assert!(
                table
                    .lazy_files_ref()
                    .iter()
                    .all(|f| f.loaded.get().is_none())
            );
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_reject_contradictory_null_counts() {
    let dir = temp_dir();
    let path = dir.join("nulls.parquet");
    let write = || {
        write_groups(
            &path,
            &[vec![("seq", ints(&[Some(2), Some(3)]))]],
            default_props(),
        );
    };
    let stats = |bounds: Option<(i64, i64)>, nulls: u64| {
        let (min, max) = (bounds.map(|b| b.0), bounds.map(|b| b.1));
        Statistics::Int64(
            ValueStatistics::new(min, max, None, Some(nulls), false)
                .with_min_is_exact(true)
                .with_max_is_exact(true),
        )
    };
    let cases = [
        // Every row NULL, yet bounds that describe values.
        (stats(Some((2, 3)), 2), None),
        // More NULLs than rows.
        (stats(None, 3), None),
        (stats(Some((2, 3)), 3), None),
        // Consistent statistics are trusted.
        (stats(None, 2), Some(ColumnEndpoints::NoValue)),
        (stats(Some((2, 3)), 0), int_range(2, 3)),
    ];
    for (stats, expected) in cases {
        write();
        rewrite_statistics(&path, |_, _| stats.clone());
        let table = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
        assert_eq!(endpoints(&table, "seq"), expected, "{stats:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_decode_binary_and_variable_length_decimals() {
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = temp_dir();
    // Binary bytes order without sign.
    let binary = dir.join("binary.parquet");
    let blobs = |values: Vec<&[u8]>| Arc::new(BinaryArray::from(values)) as ArrayRef;
    write_groups(
        &binary,
        &[
            vec![("b", blobs(vec![&[7, 0, 255], &[0x80]]))],
            vec![("b", blobs(vec![&[], &[7, 1]]))],
        ],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![binary]).unwrap();
    assert_eq!(
        endpoints(&table, "b"),
        range(ScalarValue::Binary(vec![]), ScalarValue::Binary(vec![0x80]))
    );

    // Decimals stored as minimal big-endian two's complement of varying length.
    let decimal = dir.join("decimal.parquet");
    let schema = parse_message_type("message t { OPTIONAL BYTE_ARRAY d (DECIMAL(10,2)); }");
    let file = std::fs::File::create(&decimal).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, Arc::new(schema.unwrap()), Arc::new(default_props()))
            .unwrap();
    let groups: [&[&[u8]]; 2] = [
        &[&[0x01, 0x2C], &[0xFB]],
        &[&[0x01, 0x11, 0x70], &[0xFF, 0x7F]],
    ];
    for values in groups {
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let values: Vec<_> = values.iter().map(|v| ByteArray::from(v.to_vec())).collect();
        column
            .typed::<ByteArrayType>()
            .write_batch(&values, Some(&[1, 1]), None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
    let table = ParquetTableSource::open("t", vec![decimal]).unwrap();
    let value = |v| goose_ir::decimal::checked(v, 10, 2).unwrap();
    // 300, -5, 70000 and -129 hundredths.
    assert_eq!(endpoints(&table, "d"), range(value(-129), value(70_000)));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_admit_only_the_two_winning_strings() {
    let dir = temp_dir();
    let path = dir.join("text.parquet");
    let strings = |values: [&str; 2]| Arc::new(StringArray::from(values.to_vec())) as ArrayRef;
    write_groups(
        &path,
        &[
            vec![("s", strings(["mm", "nnn"]))],
            vec![("s", strings(["b", "zzzz"]))],
            vec![("s", strings(["aaaaa", "c"]))],
        ],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    let mut requests = Vec::new();
    let proof = table
        .exact_column_endpoints("s", &|| Ok(()), &mut |bytes| {
            requests.push(bytes);
            true
        })
        .unwrap();
    assert_eq!(
        proof,
        range(
            ScalarValue::Utf8("aaaaa".into()),
            ScalarValue::Utf8("zzzz".into())
        )
    );
    assert_eq!(requests, [9]);
    // A refused admission declines the proof.
    let refused = table
        .exact_column_endpoints("s", &|| Ok(()), &mut |_| false)
        .unwrap();
    assert_eq!(refused, None);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_use_the_footer_that_was_opened() {
    let dir = temp_dir();
    let path = dir.join("snapshot.parquet");
    let write = || {
        write_groups(
            &path,
            &[vec![("seq", ints(&[Some(2), Some(3)]))]],
            default_props(),
        );
    };
    write();
    rewrite_statistics(&path, |_, _| int_bounds(1, 4, [false, false]));
    let table = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
    // Flags rewritten in place later never certify the bounds that were opened.
    write();
    rewrite_statistics(&path, |_, _| int_bounds(1, 4, [true, true]));
    assert_eq!(endpoints(&table, "seq"), None);
    let reopened = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(endpoints(&reopened, "seq"), int_range(1, 4));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_never_prove_nested_columns() {
    let dir = temp_dir();
    let path = dir.join("nested.parquet");
    // A single-leaf structure whose only leaf is NULL in every row.
    let x = Arc::new(ArrowField::new("x", ArrowType::Int64, true));
    let leaf = Arc::new(Int64Array::from(vec![None, None])) as ArrayRef;
    let payload = Arc::new(StructArray::from(vec![(x, leaf)])) as ArrayRef;
    write_groups(
        &path,
        &[vec![("k", ints(&[Some(1), Some(2)])), ("payload", payload)]],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![path]).unwrap();
    assert_eq!(endpoints(&table, "payload"), None);
    assert_eq!(endpoints(&table, "k"), int_range(1, 2));
    // The structures themselves are not NULL.
    let (morsels, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1]), &[], 32))
        .unwrap();
    let rows = table.read_morsel(&morsels[0], 32).unwrap();
    assert!(!rows[0].get_row(0)[0].is_null());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parquet_endpoints_reject_missing_truncated_and_floating_statistics() {
    let dir = temp_dir();
    let long = |c: char| c.to_string().repeat(40);
    let strings = |values: [String; 2]| Arc::new(StringArray::from(values.to_vec())) as ArrayRef;
    let floats = Arc::new(Float64Array::from(vec![1.0, f64::NAN, -2.5])) as ArrayRef;

    // Short strings stay whole, so their bounds are flagged exact.
    let exact = dir.join("exact.parquet");
    write_groups(
        &exact,
        &[vec![("s", strings(["b".into(), "a".into()]))]],
        default_props(),
    );
    let table = ParquetTableSource::open("t", vec![exact]).unwrap();
    assert_eq!(
        endpoints(&table, "s"),
        range(ScalarValue::Utf8("a".into()), ScalarValue::Utf8("b".into()))
    );

    // Truncated bounds are not values of the column.
    let truncated = dir.join("truncated.parquet");
    write_groups(
        &truncated,
        &[vec![("s", strings([long('x'), long('y')]))]],
        WriterProperties::builder()
            .set_statistics_truncate_length(Some(8))
            .build(),
    );
    let table = ParquetTableSource::open("t", vec![truncated]).unwrap();
    assert_eq!(endpoints(&table, "s"), None);

    // Floating bounds omit NaN, so they never prove MAX.
    let float = dir.join("float.parquet");
    write_groups(&float, &[vec![("f", floats)]], default_props());
    let table = ParquetTableSource::open("t", vec![float]).unwrap();
    assert_eq!(endpoints(&table, "f"), None);

    // One file without statistics leaves the whole table unproven.
    let proven = dir.join("proven.parquet");
    write_groups(
        &proven,
        &[vec![("seq", ints(&[Some(1), Some(2)]))]],
        default_props(),
    );
    let bare = dir.join("bare.parquet");
    write_groups(
        &bare,
        &[vec![("seq", ints(&[Some(3), Some(4)]))]],
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build(),
    );
    let table = ParquetTableSource::open("t", vec![proven.clone()]).unwrap();
    assert_eq!(endpoints(&table, "seq"), int_range(1, 2));
    let table = ParquetTableSource::open("t", vec![proven, bare]).unwrap();
    assert_eq!(endpoints(&table, "seq"), None);
    std::fs::remove_dir_all(dir).unwrap();
}
