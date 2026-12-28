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

fn write_multi_rg_page_indexed_parquet(
    path: &std::path::Path,
    num_rgs: usize,
    rows_per_page: usize,
    pages_per_rg: usize,
) {
    use parquet::basic::Compression;
    use parquet::basic::ZstdLevel;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 k;
                REQUIRED BYTE_ARRAY pad_a (UTF8);
                REQUIRED INT64 val;
                REQUIRED BYTE_ARRAY pad_b (UTF8);
                REQUIRED BYTE_ARRAY tag (UTF8);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("k"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("val"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("pad_a"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("pad_b"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("tag"), true)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(path).unwrap(), schema, props).unwrap();
    let rg_rows = rows_per_page * pages_per_rg;
    let dict_tags = ["alpha", "beta", "gamma", "delta"];
    for rg_idx in 0..num_rgs {
        let mut rg = writer.next_row_group().unwrap();
        let ks: Vec<i64> = (0..rg_rows as i64).collect();
        let pad_a: Vec<ByteArray> = (0..rg_rows)
            .map(|r| ByteArray::from(format!("pad_a_{rg_idx:04}_{r:05}_xxxxxxxxxxxxxxxx").as_str()))
            .collect();
        let vals: Vec<i64> = (0..rg_rows)
            .map(|r| (rg_idx as i64) * 10_000 + r as i64)
            .collect();
        let pad_b: Vec<ByteArray> = (0..rg_rows)
            .map(|r| ByteArray::from(format!("pad_b_{rg_idx:04}_{r:05}_yyyyyyyyyyyyyyyy").as_str()))
            .collect();
        let tags: Vec<ByteArray> = (0..rg_rows)
            .map(|r| ByteArray::from(dict_tags[(rg_idx + r) % dict_tags.len()]))
            .collect();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int64Type>()
            .write_batch(&ks, None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<ByteArrayType>()
            .write_batch(&pad_a, None, None)
            .unwrap();
        c1.close().unwrap();

        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        c2.close().unwrap();

        let mut c3 = rg.next_column().unwrap().unwrap();
        c3.typed::<ByteArrayType>()
            .write_batch(&pad_b, None, None)
            .unwrap();
        c3.close().unwrap();

        let mut c4 = rg.next_column().unwrap().unwrap();
        c4.typed::<ByteArrayType>()
            .write_batch(&tags, None, None)
            .unwrap();
        c4.close().unwrap();

        rg.close().unwrap();
    }
    writer.close().unwrap();
}

struct CountingDelayedStore {
    data: bytes::Bytes,
    first_pair_sem: Option<parking_lot::Mutex<Arc<asyncband::semaphore::Semaphore>>>,
    metadata_gets: std::sync::atomic::AtomicUsize,
    data_gets: std::sync::atomic::AtomicUsize,
    data_bytes: std::sync::atomic::AtomicU64,
    inflight_data: std::sync::atomic::AtomicUsize,
    peak_inflight_data: std::sync::atomic::AtomicUsize,
}

impl CountingDelayedStore {
    fn new(data: Vec<u8>, require_concurrent_pair: bool) -> Self {
        Self {
            data: bytes::Bytes::from(data),
            first_pair_sem: require_concurrent_pair.then(|| {
                parking_lot::Mutex::new(Arc::new(asyncband::semaphore::Semaphore::new(0)))
            }),
            metadata_gets: std::sync::atomic::AtomicUsize::new(0),
            data_gets: std::sync::atomic::AtomicUsize::new(0),
            data_bytes: std::sync::atomic::AtomicU64::new(0),
            inflight_data: std::sync::atomic::AtomicUsize::new(0),
            peak_inflight_data: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn reset(&self) {
        use std::sync::atomic::Ordering;
        self.metadata_gets.store(0, Ordering::SeqCst);
        self.data_gets.store(0, Ordering::SeqCst);
        self.data_bytes.store(0, Ordering::SeqCst);
        self.inflight_data.store(0, Ordering::SeqCst);
        self.peak_inflight_data.store(0, Ordering::SeqCst);
        if let Some(sem) = &self.first_pair_sem {
            *sem.lock() = Arc::new(asyncband::semaphore::Semaphore::new(0));
        }
    }
}

impl goose_io::ObjectStore for CountingDelayedStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<u64, goose_io::IoError>> {
        let len = self.data.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        self.get_with_hint(key, start, len, goose_io::CacheHint::ScanColumn)
    }

    fn get_with_hint<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
        hint: goose_io::CacheHint,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        use std::sync::atomic::Ordering;
        let data = self.data.clone();
        let sem = self.first_pair_sem.as_ref().map(|m| Arc::clone(&m.lock()));
        Box::pin(async move {
            let s = start as usize;
            let e = s + len;
            match hint {
                goose_io::CacheHint::HotMetadata => {
                    self.metadata_gets.fetch_add(1, Ordering::SeqCst);
                }
                _ => {
                    let seq = self.data_gets.fetch_add(1, Ordering::SeqCst);
                    self.data_bytes.fetch_add(len as u64, Ordering::SeqCst);
                    let cur = self.inflight_data.fetch_add(1, Ordering::SeqCst) + 1;
                    self.peak_inflight_data.fetch_max(cur, Ordering::SeqCst);
                    if let Some(sem) = sem {
                        if seq == 0 {
                            sem.acquire(1).await.forget();
                        } else if seq == 1 {
                            sem.release(1);
                        }
                    }
                    self.inflight_data.fetch_sub(1, Ordering::SeqCst);
                }
            }
            Ok(data.slice(s..e))
        })
    }
}

fn drain_table_scan(
    table: &goose_io::ParquetTableSource,
    projection: Option<&[usize]>,
    filters: &[goose_ir::Expr],
    morsel_size: usize,
    batch_size: usize,
    max_window_bytes: usize,
) -> Vec<(i64, i64, String)> {
    use goose_ir::ScalarValue;
    use goose_vector::MorselPoll;
    use goose_vector::TableSource;

    let (morsels, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            projection,
            filters,
            morsel_size,
        ))
        .unwrap();
    table.arm_morsels(&morsels);
    let mut rows = Vec::new();
    for m in &morsels {
        let mut cursor = table
            .open_morsel_cursor(m, batch_size, max_window_bytes)
            .unwrap()
            .unwrap();
        loop {
            match cursor.poll_next_batch().unwrap() {
                MorselPoll::Batch(batch) => {
                    let batch = batch.compact();
                    for r in 0..batch.num_rows {
                        let ScalarValue::Int64(k) = batch.column(0).get_scalar(r) else {
                            panic!("expected k Int64");
                        };
                        let ScalarValue::Int64(v) = batch.column(1).get_scalar(r) else {
                            panic!("expected val Int64");
                        };
                        let ScalarValue::Utf8(tag) = batch.column(2).get_scalar(r) else {
                            panic!("expected tag Utf8");
                        };
                        rows.push((k, v, tag));
                    }
                }
                MorselPoll::PendingIo { .. } => std::thread::yield_now(),
                MorselPoll::Done => break,
            }
        }
    }
    rows
}

#[test]
fn async_prefetch_coalesced_matches_naive_serial_with_page_index_and_daemon_cache() {
    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parity_page_index.parquet");
    write_multi_rg_page_indexed_parquet(&path, 40, 20, 8);
    let raw = std::fs::read(&path).unwrap();

    let open_table = |mode: ObjectStoreScanMode, max_prefetch_bytes: usize| {
        let mut table = ParquetTableSource::open("parity_pi", vec![path.clone()]).unwrap();
        let store = Arc::new(CountingDelayedStore::new(raw.clone(), false));
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(store as Arc<dyn ObjectStore>);
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 8,
            prefetch_morsels: 16,
            max_prefetch_bytes,
            ..Default::default()
        };
        table
    };

    let async_table = open_table(ObjectStoreScanMode::AsyncPrefetchCoalesced, 16 << 20);
    let serial_table = open_table(ObjectStoreScanMode::NaiveSerial, 16 << 20);
    let proj = [0usize, 2, 4];

    // Sequential queries on the SAME `async_table` simulate `goose serve` daemon reusing
    // `cf.index_cache`:
    // 1. Unselective bailout (populates `bounds[k]` for RGs 0..16, leaves `data_pages` empty).
    // 2. Dense partial page pruning (7/8 pages survive -> whole-chunk hub prefetch, non-empty
    //    cache).
    // 3. Sparse page pruning (2/8 pages survive -> sparse-page hub prefetch, dict-encoded tag).
    // 4. Disjoint multi-run page pruning (`k IN (10, 130)` -> multiple morsel runs per RG).
    // 5. Multi-window tight `max_window_bytes` over both dense and sparse page pruning.
    // 6. Warm daemon repeats of dense and sparse queries.
    let queries: Vec<(Vec<Expr>, usize, usize)> = vec![
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(0)))],
            160,
            usize::MAX,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(20)))],
            160,
            usize::MAX,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(120)))],
            160,
            usize::MAX,
        ),
        (
            vec![Expr::InList {
                expr: Box::new(col("k")),
                list: vec![
                    Expr::Literal(ScalarValue::Int64(10)),
                    Expr::Literal(ScalarValue::Int64(130)),
                ],
                negated: false,
            }],
            64,
            usize::MAX,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(20)))],
            64,
            512,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(120)))],
            64,
            512,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(20)))],
            160,
            usize::MAX,
        ),
        (
            vec![col("k").gte(Expr::Literal(ScalarValue::Int64(120)))],
            160,
            usize::MAX,
        ),
    ];

    for (idx, (filters, morsel_size, max_window_bytes)) in queries.iter().enumerate() {
        let got = drain_table_scan(
            &async_table,
            Some(&proj),
            filters,
            *morsel_size,
            32,
            *max_window_bytes,
        );
        let expected = drain_table_scan(
            &serial_table,
            Some(&proj),
            filters,
            *morsel_size,
            32,
            *max_window_bytes,
        );
        assert_eq!(got, expected, "parity mismatch on query #{idx}");
    }

    // Tight metadata prefetch budget forces multi-wave bulk prefetch without losing parity.
    let tight_budget_table = open_table(ObjectStoreScanMode::AsyncPrefetchCoalesced, 4096);
    let tight_filters = vec![col("k").gte(Expr::Literal(ScalarValue::Int64(120)))];
    let got_tight = drain_table_scan(
        &tight_budget_table,
        Some(&proj),
        &tight_filters,
        160,
        32,
        usize::MAX,
    );
    let exp_tight = drain_table_scan(
        &serial_table,
        Some(&proj),
        &tight_filters,
        160,
        32,
        usize::MAX,
    );
    assert_eq!(got_tight, exp_tight);
}

#[test]
fn cold_s3_page_index_coalesces_metadata_waves_and_keeps_async_hub_active() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rtt_bound_page_index.parquet");
    let num_rgs = 48usize;
    let rows_per_page = 40usize;
    let pages_per_rg = 8usize;
    write_multi_rg_page_indexed_parquet(&path, num_rgs, rows_per_page, pages_per_rg);
    let raw = std::fs::read(&path).unwrap();

    let store = Arc::new(CountingDelayedStore::new(raw, true));
    let mut table = ParquetTableSource::open("rtt_pi", vec![path]).unwrap();
    for file in table.files_mut() {
        *file.tail_bytes_mut() = None;
    }
    *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
    *table.object_store_opts_mut() = ObjectStoreScanOptions {
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        io_concurrency: 8,
        prefetch_morsels: 16,
        max_prefetch_bytes: 16 << 20,
        ..Default::default()
    };
    let proj = [0usize, 2, 4];

    // Query 1: unselective predicate bails out after 16 RGs (1 coalesced probe wave).
    store.reset();
    let q1 = drain_table_scan(
        &table,
        Some(&proj),
        &[col("k").gte(Expr::Literal(ScalarValue::Int64(0)))],
        320,
        64,
        usize::MAX,
    );
    assert_eq!(q1.len(), num_rgs * rows_per_page * pages_per_rg);
    let q1_meta_gets = store.metadata_gets.load(Ordering::SeqCst);
    assert!(
        q1_meta_gets <= 4,
        "expected <= 4 coalesced metadata GETs on bailout probe wave, got {q1_meta_gets}"
    );

    // Query 2: dense partial page pruning (`pages.is_some()` on all 48 RGs) AFTER Query 1
    // already populated `index_cache` for RGs 0..16 (daemon mode!). Must coalesce missing
    // metadata into <= 8 GETs (not 96+ serial GETs) AND run `MorselPrefetchHub` concurrently.
    store.reset();
    let q2 = drain_table_scan(
        &table,
        Some(&proj),
        &[col("k").gte(Expr::Literal(ScalarValue::Int64(40)))],
        320,
        64,
        usize::MAX,
    );
    assert_eq!(q2.len(), num_rgs * rows_per_page * (pages_per_rg - 1));
    let q2_meta_gets = store.metadata_gets.load(Ordering::SeqCst);
    let q2_peak_inflight = store.peak_inflight_data.load(Ordering::SeqCst);
    let q2_data_bytes = store.data_bytes.load(Ordering::SeqCst);
    assert!(
        q2_meta_gets <= 8,
        "daemon non-empty index_cache regressed to {q2_meta_gets} metadata GETs for {num_rgs} RGs"
    );
    assert!(
        q2_peak_inflight >= 2,
        "expected MorselPrefetchHub async overlap (>= 2 in-flight data GETs) when pages.is_some(), got {q2_peak_inflight}"
    );

    // Query 3: warm daemon repeat of Query 2 hits `index_cache` 100% with 0 metadata GETs.
    store.reset();
    let q3 = drain_table_scan(
        &table,
        Some(&proj),
        &[col("k").gte(Expr::Literal(ScalarValue::Int64(40)))],
        320,
        64,
        usize::MAX,
    );
    assert_eq!(q3, q2);
    assert_eq!(
        store.metadata_gets.load(Ordering::SeqCst),
        0,
        "warm index_cache should issue 0 metadata GETs"
    );

    // Query 4: sparse page pruning (1/8 pages survive -> sparse hub prefetch) stays async
    // and transfers strictly fewer wire bytes than dense prefetch.
    store.reset();
    let q4 = drain_table_scan(
        &table,
        Some(&proj),
        &[col("k").gte(Expr::Literal(ScalarValue::Int64(280)))],
        320,
        64,
        usize::MAX,
    );
    assert_eq!(q4.len(), num_rgs * rows_per_page);
    let q4_peak_inflight = store.peak_inflight_data.load(Ordering::SeqCst);
    let q4_data_bytes = store.data_bytes.load(Ordering::SeqCst);
    assert!(
        q4_peak_inflight >= 2,
        "expected async MorselPrefetchHub overlap on sparse page prefetch, got {q4_peak_inflight}"
    );
    assert!(
        q4_data_bytes < q2_data_bytes,
        "expected sparse hub prefetch ({q4_data_bytes} B) < dense ({q2_data_bytes} B)"
    );
}

fn write_sparse_defer_parquet(
    path: &std::path::Path,
    num_rgs: usize,
    rows_per_page: usize,
    pages_per_rg: usize,
    clustered: bool,
) {
    use parquet::basic::Compression;
    use parquet::basic::ZstdLevel;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 k;
                REQUIRED INT64 val;
                REQUIRED BYTE_ARRAY payload (UTF8);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("k"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("val"), false)
            .set_column_dictionary_enabled(
                parquet::schema::types::ColumnPath::from("payload"),
                false,
            )
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(path).unwrap(), schema, props).unwrap();
    let rg_rows = rows_per_page * pages_per_rg;
    for rg_idx in 0..num_rgs {
        let mut rg = writer.next_row_group().unwrap();
        let ks: Vec<i64> = if clustered {
            // Every page has min(k) = -100, max(k) = 100 so static PageIndex cannot prune any
            // page and static range selectivity (~1/201 < SPARSE_PASS_RATE) defers payload
            // columns, while exact `k = 0` matches only 1.56% of rows all inside page 0.
            (0..rg_rows)
                .map(|r| {
                    if r < 64 {
                        0
                    } else if r % 2 == 0 {
                        -100
                    } else {
                        100
                    }
                })
                .collect()
        } else {
            // Unordered 2% match (`k = 0` every 50th row): every page has min = 0, max = 49
            // and multiple surviving rows so sparse page reading skips 0 pages.
            (0..rg_rows).map(|r| (r % 50) as i64).collect()
        };
        let vals: Vec<i64> = (0..rg_rows)
            .map(|r| (rg_idx as i64) * 100_000 + r as i64)
            .collect();
        let payloads: Vec<ByteArray> = (0..rg_rows)
            .map(|r| {
                ByteArray::from(
                    format!("rg{rg_idx:04}_row{r:05}_payload_body_0123456789abcdef").as_str(),
                )
            })
            .collect();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int64Type>()
            .write_batch(&ks, None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        c1.close().unwrap();

        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<ByteArrayType>()
            .write_batch(&payloads, None, None)
            .unwrap();
        c2.close().unwrap();

        rg.close().unwrap();
    }
    writer.close().unwrap();
}

struct OffsetTrackingStore {
    data: bytes::Bytes,
    offset_regions: Vec<(u64, u64)>,
    payload_regions: Vec<(u64, u64)>,
    first_pair_sem: Option<parking_lot::Mutex<Arc<asyncband::semaphore::Semaphore>>>,
    offset_gets: std::sync::atomic::AtomicUsize,
    data_gets: std::sync::atomic::AtomicUsize,
    payload_bytes: std::sync::atomic::AtomicU64,
    inflight_data: std::sync::atomic::AtomicUsize,
    peak_inflight_data: std::sync::atomic::AtomicUsize,
}

impl OffsetTrackingStore {
    fn new(
        data: Vec<u8>,
        meta: &parquet::file::metadata::ParquetMetaData,
        require_concurrent_pair: bool,
    ) -> Self {
        let mut offset_regions = Vec::new();
        let mut payload_regions = Vec::new();
        for rg in meta.row_groups() {
            for col in 1..rg.num_columns() {
                if let Some(r) = rg.column(col).offset_index_range() {
                    offset_regions.push((r.start, r.end));
                }
                let (start, len) = rg.column(col).byte_range();
                payload_regions.push((start, start + len));
            }
        }
        Self {
            data: bytes::Bytes::from(data),
            offset_regions,
            payload_regions,
            first_pair_sem: require_concurrent_pair.then(|| {
                parking_lot::Mutex::new(Arc::new(asyncband::semaphore::Semaphore::new(0)))
            }),
            offset_gets: std::sync::atomic::AtomicUsize::new(0),
            data_gets: std::sync::atomic::AtomicUsize::new(0),
            payload_bytes: std::sync::atomic::AtomicU64::new(0),
            inflight_data: std::sync::atomic::AtomicUsize::new(0),
            peak_inflight_data: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn overlaps(regions: &[(u64, u64)], start: u64, end: u64) -> bool {
        regions.iter().any(|&(s, e)| start < e && end > s)
    }
}

impl goose_io::ObjectStore for OffsetTrackingStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<u64, goose_io::IoError>> {
        let len = self.data.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        self.get_with_hint(key, start, len, goose_io::CacheHint::ScanColumn)
    }

    fn get_with_hint<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
        hint: goose_io::CacheHint,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        use std::sync::atomic::Ordering;
        let data = self.data.clone();
        let sem = self.first_pair_sem.as_ref().map(|m| Arc::clone(&m.lock()));
        let end = start + len as u64;
        let is_offset = Self::overlaps(&self.offset_regions, start, end);
        let is_payload = Self::overlaps(&self.payload_regions, start, end);
        Box::pin(async move {
            if hint != goose_io::CacheHint::HotMetadata {
                if is_offset {
                    self.offset_gets.fetch_add(1, Ordering::SeqCst);
                } else {
                    let seq = self.data_gets.fetch_add(1, Ordering::SeqCst);
                    if is_payload {
                        self.payload_bytes.fetch_add(len as u64, Ordering::SeqCst);
                    }
                    let cur = self.inflight_data.fetch_add(1, Ordering::SeqCst) + 1;
                    self.peak_inflight_data.fetch_max(cur, Ordering::SeqCst);
                    if let Some(sem) = sem {
                        if seq == 0 {
                            sem.acquire(1).await.forget();
                        } else if seq == 1 {
                            sem.release(1);
                        }
                    }
                    self.inflight_data.fetch_sub(1, Ordering::SeqCst);
                }
            }
            Ok(data.slice(start as usize..end as usize))
        })
    }
}

#[test]
fn unordered_low_selectivity_bails_out_sparse_defer_and_promotes_to_prefetch_hub() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unordered_sparse_defer.parquet");
    let num_rgs = 64usize;
    let rows_per_page = 512usize;
    let pages_per_rg = 8usize;
    let rg_rows = rows_per_page * pages_per_rg;
    write_sparse_defer_parquet(&path, num_rgs, rows_per_page, pages_per_rg, false);
    let raw = std::fs::read(&path).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    assert!(
        meta.row_group(0).column(1).offset_index_length().unwrap() >= 32
            && meta.row_group(0).column(2).offset_index_length().unwrap() >= 32,
        "test file must trigger sparse_deferred_cols (>= 32 B offset index)"
    );

    let open = |mode: ObjectStoreScanMode, require_concurrent: bool| {
        let store = Arc::new(OffsetTrackingStore::new(
            raw.clone(),
            meta,
            require_concurrent,
        ));
        let mut table = ParquetTableSource::open("unordered_sd", vec![path.clone()]).unwrap();
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 8,
            prefetch_morsels: 8,
            max_prefetch_bytes: 16 << 20,
            ..Default::default()
        };
        (table, store)
    };

    let (async_table, async_store) = open(ObjectStoreScanMode::AsyncPrefetchCoalesced, true);
    let (serial_table, _) = open(ObjectStoreScanMode::NaiveSerial, false);
    let filters = [col("k").eq(Expr::Literal(ScalarValue::Int64(0)))];
    let proj = [0usize, 1, 2];

    let got = drain_table_scan(
        &async_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    let expected = drain_table_scan(
        &serial_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    assert_eq!(got, expected);
    assert!(!got.is_empty());

    let offset_gets = async_store.offset_gets.load(Ordering::SeqCst);
    let data_gets = async_store.data_gets.load(Ordering::SeqCst);
    let peak_inflight = async_store.peak_inflight_data.load(Ordering::SeqCst);
    let min_probes = goose_parquet::filter::AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES as usize;
    assert!(
        (min_probes..=min_probes + 2).contains(&offset_gets),
        "expected {min_probes}..={} offset GETs before bailout across {num_rgs} RGs, got {offset_gets}",
        min_probes + 2
    );
    assert!(
        peak_inflight >= 2,
        "expected MorselPrefetchHub concurrent overlap (>= 2), got {peak_inflight}"
    );
    // Without sparse-defer promotion into MorselPrefetchHub, every surviving RG issues 1 hub
    // filter GET + 1 on-demand payload GET (>= 2 * num_rgs = 128). With promotion after warmup
    // (RG 16) + lookahead (8), the remaining ~40 RGs coalesce filter + payload into 1 GET.
    assert!(
        data_gets < num_rgs + 36,
        "expected promoted RGs to coalesce filter+payload in MorselPrefetchHub (< {} data GETs), got {data_gets}",
        num_rgs + 36
    );
}

#[test]
fn clustered_low_selectivity_keeps_sparse_defer_active_and_saves_wire_bytes() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("clustered_sparse_defer.parquet");
    let num_rgs = 32usize;
    let rows_per_page = 512usize;
    let pages_per_rg = 8usize;
    let rg_rows = rows_per_page * pages_per_rg;
    write_sparse_defer_parquet(&path, num_rgs, rows_per_page, pages_per_rg, true);
    let raw = std::fs::read(&path).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    let full_payload_bytes: u64 = meta
        .row_groups()
        .iter()
        .flat_map(|rg| (1..rg.num_columns()).map(|c| rg.column(c).byte_range().1))
        .sum();

    let open = |mode: ObjectStoreScanMode| {
        let store = Arc::new(OffsetTrackingStore::new(raw.clone(), meta, false));
        let mut table = ParquetTableSource::open("clustered_sd", vec![path.clone()]).unwrap();
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 8,
            prefetch_morsels: 8,
            max_prefetch_bytes: 16 << 20,
            ..Default::default()
        };
        (table, store)
    };

    let (async_table, async_store) = open(ObjectStoreScanMode::AsyncPrefetchCoalesced);
    let (serial_table, _) = open(ObjectStoreScanMode::NaiveSerial);
    let filters = [col("k").eq(Expr::Literal(ScalarValue::Int64(0)))];
    let proj = [0usize, 1, 2];

    let got = drain_table_scan(
        &async_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    let expected = drain_table_scan(
        &serial_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    assert_eq!(got, expected);
    assert_eq!(got.len(), num_rgs * 64);

    let offset_gets = async_store.offset_gets.load(Ordering::SeqCst);
    let payload_bytes = async_store.payload_bytes.load(Ordering::SeqCst);
    assert_eq!(
        offset_gets, num_rgs,
        "clustered low-selectivity scan must keep sparse deferral active across all {num_rgs} RGs"
    );
    assert!(
        payload_bytes * 2 < full_payload_bytes,
        "expected clustered sparse reads ({payload_bytes} B) to transfer < 50% of full payload ({full_payload_bytes} B)"
    );
}

#[test]
fn static_page_index_pruned_rgs_do_not_poison_late_sparse_defer() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use parquet::basic::Compression;
    use parquet::basic::ZstdLevel;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = tempfile::tempdir().unwrap();
    let path = dir
        .path()
        .join("static_then_clustered_sparse_defer.parquet");
    let num_static_rgs = 8usize;
    let num_clustered_rgs = 16usize;
    let rows_per_page = 512usize;
    let pages_per_rg = 8usize;
    let rg_rows = rows_per_page * pages_per_rg;

    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 k;
                REQUIRED INT64 val;
                REQUIRED BYTE_ARRAY payload (UTF8);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("k"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("val"), false)
            .set_column_dictionary_enabled(
                parquet::schema::types::ColumnPath::from("payload"),
                false,
            )
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    for rg_idx in 0..(num_static_rgs + num_clustered_rgs) {
        let mut rg = writer.next_row_group().unwrap();
        let ks: Vec<i64> = if rg_idx < num_static_rgs {
            // Sorted per RG: static PageIndex prunes `k = 0` to page 0 (`bounds = 0..512`,
            // `bounds.len() < rg_rows`) while `est_selectivity = 1/4096 < SPARSE_PASS_RATE`
            // keeps payload columns in `sparse_deferred_cols`.
            (0..rg_rows as i64).collect()
        } else {
            // Unprunable page bounds `[-100, 100]` with clustered matches in page 0 (`0..64`):
            // relies on late `PendingFilterIo::Offsets` + sparse payload reads.
            (0..rg_rows)
                .map(|r| {
                    if r < 64 {
                        0
                    } else if r % 2 == 0 {
                        -100
                    } else {
                        100
                    }
                })
                .collect()
        };
        let vals: Vec<i64> = (0..rg_rows)
            .map(|r| (rg_idx as i64) * 100_000 + r as i64)
            .collect();
        let payloads: Vec<ByteArray> = (0..rg_rows)
            .map(|r| {
                ByteArray::from(
                    format!("rg{rg_idx:04}_row{r:05}_payload_body_0123456789abcdef").as_str(),
                )
            })
            .collect();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int64Type>()
            .write_batch(&ks, None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        c1.close().unwrap();

        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<ByteArrayType>()
            .write_batch(&payloads, None, None)
            .unwrap();
        c2.close().unwrap();

        rg.close().unwrap();
    }
    writer.close().unwrap();

    let raw = std::fs::read(&path).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    let full_payload_bytes: u64 = meta
        .row_groups()
        .iter()
        .flat_map(|rg| (1..rg.num_columns()).map(|c| rg.column(c).byte_range().1))
        .sum();

    let open = |mode: ObjectStoreScanMode| {
        let store = Arc::new(OffsetTrackingStore::new(raw.clone(), meta, false));
        let mut table =
            ParquetTableSource::open("static_then_clustered", vec![path.clone()]).unwrap();
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 8,
            prefetch_morsels: 8,
            max_prefetch_bytes: 16 << 20,
            ..Default::default()
        };
        (table, store)
    };

    let (async_table, async_store) = open(ObjectStoreScanMode::AsyncPrefetchCoalesced);
    let (serial_table, _) = open(ObjectStoreScanMode::NaiveSerial);
    let filters = [col("k").eq(Expr::Literal(ScalarValue::Int64(0)))];
    let proj = [0usize, 1, 2];

    let got = drain_table_scan(
        &async_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    let expected = drain_table_scan(
        &serial_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    assert_eq!(got, expected);
    assert_eq!(got.len(), num_static_rgs + num_clustered_rgs * 64);

    let offset_gets = async_store.offset_gets.load(Ordering::SeqCst);
    let payload_bytes = async_store.payload_bytes.load(Ordering::SeqCst);
    assert_eq!(
        offset_gets, num_clustered_rgs,
        "static PageIndex-pruned leading RGs must not poison late sparse deferral on trailing clustered RGs"
    );
    assert!(
        payload_bytes * 2 < full_payload_bytes,
        "expected sparse reads ({payload_bytes} B) to transfer < 50% of full payload ({full_payload_bytes} B)"
    );
}

#[test]
fn starved_downstream_stage_promotes_deferred_and_sparse_cols_via_morsel_survival() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use parquet::basic::Compression;
    use parquet::basic::ZstdLevel;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("starved_downstream_stage.parquet");
    let num_rgs = 48usize;
    let rows_per_page = 512usize;
    let pages_per_rg = 8usize;
    let rg_rows = rows_per_page * pages_per_rg;

    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 rf_key;
                REQUIRED BYTE_ARRAY flag (UTF8);
                REQUIRED INT64 val;
                REQUIRED BYTE_ARRAY payload (UTF8);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .set_column_dictionary_enabled(
                parquet::schema::types::ColumnPath::from("rf_key"),
                false,
            )
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("flag"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("val"), false)
            .set_column_dictionary_enabled(
                parquet::schema::types::ColumnPath::from("payload"),
                false,
            )
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    for rg_idx in 0..num_rgs {
        let mut rg = writer.next_row_group().unwrap();
        // ~1.6% pass rf_key = 0 (~64 rows/RG, 8 per page across all 8 pages -> unordered).
        // Downstream `flag = 'A'` only ever sees ~64 rows/RG (~3,072 total << 65,536 warmup),
        // keeping 16 rows/RG (2 per page across all 8 pages -> 0% sparse page savings).
        let rf_keys: Vec<i64> = (0..rg_rows)
            .map(|r| {
                if r % 64 == 0 {
                    0
                } else if r % 2 == 0 {
                    -100
                } else {
                    100
                }
            })
            .collect();
        let flags: Vec<ByteArray> = (0..rg_rows)
            .map(|r| {
                let s = match (r / 64) % 4 {
                    0 => "A",
                    1 => "B",
                    2 => "C",
                    _ => "D",
                };
                ByteArray::from(s)
            })
            .collect();
        let vals: Vec<i64> = (0..rg_rows)
            .map(|r| (rg_idx as i64) * 100_000 + r as i64)
            .collect();
        let payloads: Vec<ByteArray> = (0..rg_rows)
            .map(|r| {
                ByteArray::from(
                    format!("rg{rg_idx:04}_row{r:05}_starved_payload_body_0123456789").as_str(),
                )
            })
            .collect();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int64Type>()
            .write_batch(&rf_keys, None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<ByteArrayType>()
            .write_batch(&flags, None, None)
            .unwrap();
        c1.close().unwrap();

        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        c2.close().unwrap();

        let mut c3 = rg.next_column().unwrap().unwrap();
        c3.typed::<ByteArrayType>()
            .write_batch(&payloads, None, None)
            .unwrap();
        c3.close().unwrap();

        rg.close().unwrap();
    }
    writer.close().unwrap();

    let raw = std::fs::read(&path).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    let open = |mode: ObjectStoreScanMode| {
        let store = Arc::new(OffsetTrackingStore::new(raw.clone(), meta, false));
        let mut table = ParquetTableSource::open("starved_stage", vec![path.clone()]).unwrap();
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
        // High concurrency (32) would freeze 32/48 RGs at t=0 without warmup pacing.
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 32,
            prefetch_morsels: 32,
            max_prefetch_bytes: 32 << 20,
            ..Default::default()
        };
        (table, store)
    };

    let (async_table, async_store) = open(ObjectStoreScanMode::AsyncPrefetchCoalesced);
    let (serial_table, _) = open(ObjectStoreScanMode::NaiveSerial);
    let filters = [
        col("rf_key").eq(Expr::Literal(ScalarValue::Int64(0))),
        col("flag").eq(Expr::Literal(ScalarValue::Utf8("A".to_owned()))),
    ];
    let proj = [0usize, 2, 3];

    let got = drain_table_scan(
        &async_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    let expected = drain_table_scan(
        &serial_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    assert_eq!(got, expected);
    assert_eq!(got.len(), num_rgs * 16);

    let offset_gets = async_store.offset_gets.load(Ordering::SeqCst);
    let data_gets = async_store.data_gets.load(Ordering::SeqCst);
    let min_probes = goose_parquet::filter::AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES as usize;
    assert!(
        (min_probes..=min_probes + 2).contains(&offset_gets),
        "expected {min_probes}..={} offset GETs before bailout, got {offset_gets}",
        min_probes + 2
    );
    // Without end-to-end morsel survival + warmup pacing, `flag` never warms up (< 65,536 rows),
    // deadlocking payload promotion across all 48 RGs (>= 96 data GETs). With morsel survival
    // tracking and warmup pacing, only the first 16 warmup RGs + <= 8 in-flight lookahead RGs
    // issue on-demand payload GETs, and the remaining ~24 RGs coalesce filter + payload into
    // 1 GET each.
    assert!(
        data_gets < num_rgs + 28,
        "expected coalesced promotion despite starved downstream stage (< {} data GETs), got {data_gets}",
        num_rgs + 28
    );
}

#[test]
fn static_page_index_pruned_rgs_do_not_inflate_morsel_survival_rate() {
    use std::sync::atomic::Ordering;

    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use parquet::basic::Compression;
    use parquet::basic::ZstdLevel;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("static_128_then_clustered_16.parquet");
    let num_static_rgs = 128usize;
    let num_clustered_rgs = 16usize;
    let rows_per_page = 512usize;
    let pages_per_rg = 8usize;
    let rg_rows = rows_per_page * pages_per_rg;

    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 k;
                REQUIRED INT64 val;
                REQUIRED BYTE_ARRAY payload (UTF8);
            }",
        )
        .unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("k"), false)
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("val"), false)
            .set_column_dictionary_enabled(
                parquet::schema::types::ColumnPath::from("payload"),
                false,
            )
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    for rg_idx in 0..(num_static_rgs + num_clustered_rgs) {
        let mut rg = writer.next_row_group().unwrap();
        let ks: Vec<i64> = if rg_idx < num_static_rgs {
            // Leading 128 RGs: page 0 holds 64 matches (`k = 0`) and 448 non-matches (`1`),
            // while pages 1..8 hold strictly positive keys (`>= 10`). Static PageIndex prunes
            // each RG to page 0 (512 rows -> 64 matches: 12.5% of the pruned page, but only
            // 1.5625% < SPARSE_PASS_RATE = 6.25% of the 4096-row RG).
            (0..rg_rows)
                .map(|r| {
                    if r < 64 {
                        0
                    } else if r < rows_per_page {
                        1
                    } else {
                        10 + (r as i64)
                    }
                })
                .collect()
        } else {
            // Trailing 16 RGs: every page spans [-100, 100] so static PageIndex cannot prune,
            // while all 64 matches remain clustered in page 0 (1.5625% of 4096 rows).
            (0..rg_rows)
                .map(|r| {
                    if r < 64 {
                        0
                    } else if r % 2 == 0 {
                        -100
                    } else {
                        100
                    }
                })
                .collect()
        };
        let vals: Vec<i64> = (0..rg_rows)
            .map(|r| (rg_idx as i64) * 100_000 + r as i64)
            .collect();
        let payloads: Vec<ByteArray> = (0..rg_rows)
            .map(|r| {
                ByteArray::from(
                    format!("rg{rg_idx:04}_row{r:05}_clustered_payload_body_0123456789").as_str(),
                )
            })
            .collect();

        let mut c0 = rg.next_column().unwrap().unwrap();
        c0.typed::<Int64Type>()
            .write_batch(&ks, None, None)
            .unwrap();
        c0.close().unwrap();

        let mut c1 = rg.next_column().unwrap().unwrap();
        c1.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        c1.close().unwrap();

        let mut c2 = rg.next_column().unwrap().unwrap();
        c2.typed::<ByteArrayType>()
            .write_batch(&payloads, None, None)
            .unwrap();
        c2.close().unwrap();

        rg.close().unwrap();
    }
    writer.close().unwrap();

    let raw = std::fs::read(&path).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    let trailing_full_payload_bytes: u64 = meta.row_groups()[num_static_rgs..]
        .iter()
        .flat_map(|rg| (1..rg.num_columns()).map(|c| rg.column(c).byte_range().1))
        .sum();
    let all_full_payload_bytes: u64 = meta
        .row_groups()
        .iter()
        .flat_map(|rg| (1..rg.num_columns()).map(|c| rg.column(c).byte_range().1))
        .sum();

    let open = |mode: ObjectStoreScanMode| {
        let store = Arc::new(OffsetTrackingStore::new(raw.clone(), meta, false));
        let mut table =
            ParquetTableSource::open("static_128_then_clustered", vec![path.clone()]).unwrap();
        for file in table.files_mut() {
            *file.tail_bytes_mut() = None;
        }
        *table.object_store_mut() = Some(Arc::clone(&store) as Arc<dyn ObjectStore>);
        *table.object_store_opts_mut() = ObjectStoreScanOptions {
            mode,
            io_concurrency: 8,
            prefetch_morsels: 8,
            max_prefetch_bytes: 16 << 20,
            ..Default::default()
        };
        (table, store)
    };

    let (async_table, async_store) = open(ObjectStoreScanMode::AsyncPrefetchCoalesced);
    let (serial_table, _) = open(ObjectStoreScanMode::NaiveSerial);
    let filters = [col("k").eq(Expr::Literal(ScalarValue::Int64(0)))];
    let proj = [0usize, 1, 2];

    let got = drain_table_scan(
        &async_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    let expected = drain_table_scan(
        &serial_table,
        Some(&proj),
        &filters,
        rg_rows,
        256,
        usize::MAX,
    );
    assert_eq!(got, expected);
    assert_eq!(got.len(), (num_static_rgs + num_clustered_rgs) * 64);

    // Every trailing unpruned RG must keep sparse deferral active rather than promoting full
    // payload chunks from an inflated 64/512 = 12.5% rate on the leading PageIndex-pruned RGs.
    let offset_gets = async_store.offset_gets.load(Ordering::SeqCst);
    let payload_bytes = async_store.payload_bytes.load(Ordering::SeqCst);
    assert_eq!(
        offset_gets, num_clustered_rgs,
        "128 leading static PageIndex-pruned RGs (64/512) must not inflate morsel survival and disable sparse defer on trailing clustered RGs"
    );
    assert!(
        payload_bytes * 2 < all_full_payload_bytes,
        "expected sparse payload transfer ({payload_bytes} B) < 50% of full payload ({all_full_payload_bytes} B; trailing full {trailing_full_payload_bytes} B)"
    );
}
