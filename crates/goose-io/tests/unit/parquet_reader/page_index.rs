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

use goose_io::object_store::CoalesceOptions;
use goose_io::parquet_decoder::EarlyPredicate;
use goose_io::test_utils::parquet_reader::CachedParquetFileTestExt;
use goose_ir::DataType;

#[test]
fn page_index_compares_decimal_runtime_bounds_at_column_scale() {
    use goose_vector::runtime_filter::RuntimeFilter;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 amount (DECIMAL(10,2)); }").unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut amount = rg.next_column().unwrap().unwrap();
    amount
        .typed::<Int64Type>()
        .write_batch(&(0..64).collect::<Vec<_>>(), None, None)
        .unwrap();
    amount.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();

    let file = goose_io::test_utils::parquet_reader::metadata::load_single_parquet_file(
        path.to_str().unwrap(),
        None,
        None,
        None,
        false,
    )
    .unwrap();
    let plan = |filter: RuntimeFilter| {
        let predicates = vec![(0, vec![EarlyPredicate::Runtime(filter)])];
        file.plan_pages(0, &[0], &predicates, None, CoalesceOptions::default(), None)
            .unwrap()
    };
    let decimal = DataType::Decimal(10, 2);
    let matching = RuntimeFilter::from_i64_keys("amount", &[25]).with_logical_type(decimal.clone());
    let page = plan(matching).unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0], 24..32);

    let unselective =
        RuntimeFilter::from_i64_range("amount", 0, 63, 1.0).with_logical_type(decimal);
    assert!(plan(unselective).is_none());

    let incompatible =
        RuntimeFilter::from_i64_keys("amount", &[25]).with_logical_type(DataType::Decimal(10, 3));
    assert!(plan(incompatible).is_none());
    assert!(plan(RuntimeFilter::from_i64_keys("amount", &[25])).is_none());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn page_pruned_parquet_morsel_bytes_are_invariant_to_driver_count() {
    use goose_io::ParquetTableSource;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use goose_vector::TableSource;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_pruned_drivers.parquet");
    let schema = Arc::new(parse_message_type("message root { REQUIRED INT64 v; }").unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(256)
            .set_write_batch_size(256)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    for base in [0, 0, 512] {
        let mut rg = writer.next_row_group().unwrap();
        let mut col_writer = rg.next_column().unwrap().unwrap();
        let vals: Vec<i64> = (base..base + 512).collect();
        col_writer
            .typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        col_writer.close().unwrap();
        rg.close().unwrap();
    }
    writer.close().unwrap();

    let src = ParquetTableSource::open("page_pruned_drivers", vec![path]).unwrap();
    let filter = col("v").lt(Expr::Literal(ScalarValue::Int64(256)));
    let plan_for = |drivers| {
        let (morsels, stats) = src
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(None, std::slice::from_ref(&filter), 256)
                    .with_drivers(drivers),
            )
            .unwrap();
        let planned_bytes: u64 = morsels
            .iter()
            .map(|m| m.planned_scan_bytes().expect("weighted parquet morsel"))
            .sum();
        let mut rows = 0usize;
        for m in &morsels {
            for b in src.read_morsel(m, 256).unwrap() {
                rows += b.num_rows;
            }
        }
        (planned_bytes, stats.bytes_scanned, rows)
    };
    let (bytes_1, total_1, rows_1) = plan_for(1);
    let (bytes_2, total_2, rows_2) = plan_for(2);
    assert_eq!(total_1, total_2);
    assert_eq!(rows_1, 512);
    assert_eq!(rows_2, 512);
    assert_eq!(bytes_1, bytes_2);
    assert!(bytes_1 > 0 && bytes_1 < total_1);

    // Skip two groups and the first page of the last group. Deletes are file-relative.
    let filter = col("v").gt(Expr::Literal(ScalarValue::Int64(767)));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filter], 256))
        .unwrap();
    let mut rows = Vec::new();
    for m in morsels {
        let masked =
            goose_io::test_utils::parquet_reader::with_delete_positions(&m, &[1280, 1344, 1535]);
        for b in src.read_morsel(&masked, 64).unwrap() {
            let b = b.compact();
            rows.extend((0..b.num_rows).map(|i| b.column(0).get_scalar(i)));
        }
    }
    assert_eq!(
        rows,
        (769..1023)
            .filter(|&v| v != 832)
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>()
    );
}

#[test]
fn mixed_sequential_and_indexed_fallback_preserves_row_alignment() {
    use goose_io::ObjectStore;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use goose_vector::MorselPoll;
    use goose_vector::TableSource;
    use parquet::basic::Compression;
    use parquet::basic::GzipLevel;
    use parquet::data_type::Int32Type;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::ColumnPath;

    // Column 0 uses GZIP (forces stateful Sequential reader); Column 1 uses UNCOMPRESSED PLAIN
    // INT32 with PageIndex enabled. Under a tight `max_window_bytes = 256` (`page_budget = 32`),
    // Column 1 enters `PayloadColumn::Indexed`, overflows `page_budget` in `decode_indexed_window`
    // (`Ok(None)`), and triggers `PendingIndexedWindowIo::Whole` AFTER Column 0 already decoded
    // window 0 — requiring `ws.window_vecs` to preserve Column 0 rather than re-advancing it.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed_window_fallback.parquet");
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 seq_col; REQUIRED INT32 plain_col; }")
            .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .set_column_compression(
                ColumnPath::from("seq_col"),
                Compression::GZIP(GzipLevel::default()),
            )
            .set_column_compression(ColumnPath::from("plain_col"), Compression::UNCOMPRESSED)
            .build(),
    );
    let total_rows = 128usize;
    let seq_vals: Vec<i64> = (0..total_rows as i64).collect();
    let plain_vals: Vec<i32> = (0..total_rows as i32).map(|v| v * 10 + 7).collect();
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut c0 = rg.next_column().unwrap().unwrap();
    c0.typed::<Int64Type>()
        .write_batch(&seq_vals, None, None)
        .unwrap();
    c0.close().unwrap();
    let mut c1 = rg.next_column().unwrap().unwrap();
    c1.typed::<Int32Type>()
        .write_batch(&plain_vals, None, None)
        .unwrap();
    c1.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();

    let mut table = ParquetTableSource::open("mixed_win", vec![path]).unwrap();
    let sim = goose_io::SimulatedObjectStore::new(goose_io::SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..Default::default()
    });
    for file in table.files_mut() {
        *file.tail_bytes_mut() = None;
    }
    *table.object_store_mut() = Some(Arc::new(sim) as Arc<dyn ObjectStore>);

    // Verify both unfiltered and page-pruned (skipping page 0 via `plain_col >= 327`) scans.
    for (filters, expected_start) in [
        (vec![], 0usize),
        (
            vec![col("plain_col").gte(Expr::Literal(ScalarValue::Int32(327)))],
            32usize,
        ),
    ] {
        let (morsels, _) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filters, 32))
            .unwrap();
        let mut pairs = Vec::new();
        for m in &morsels {
            let mut cursor = table.open_morsel_cursor(m, 32, 256).unwrap().unwrap();
            loop {
                match cursor.poll_next_batch().unwrap() {
                    MorselPoll::Batch(batch) => {
                        let batch = batch.compact();
                        for r in 0..batch.num_rows {
                            let ScalarValue::Int64(a) = batch.column(0).get_scalar(r) else {
                                panic!("expected Int64");
                            };
                            let ScalarValue::Int32(b) = batch.column(1).get_scalar(r) else {
                                panic!("expected Int32");
                            };
                            pairs.push((a, b));
                        }
                    }
                    MorselPoll::PendingIo { .. } => std::thread::yield_now(),
                    MorselPoll::Done => break,
                }
            }
        }
        let expected: Vec<(i64, i32)> = seq_vals[expected_start..]
            .iter()
            .copied()
            .zip(plain_vals[expected_start..].iter().copied())
            .collect();
        assert_eq!(pairs, expected);
    }
}
