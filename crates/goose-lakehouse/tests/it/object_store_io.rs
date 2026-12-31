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

#[path = "../common/simulated_store.rs"]
mod simulated_store;

use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use goose_io::ByteRange;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::TableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

use super::common::TestDir;

// Keep data pages outside the initial footer range in tests that observe
// on-demand GETs. Column chunk offsets remain relative to the file start.
fn with_nonresident_pages(path: &std::path::Path) -> bytes::Bytes {
    let mut bytes = std::fs::read(path).unwrap();
    let end = bytes.len();
    let metadata_len = u32::from_le_bytes(bytes[end - 8..end - 4].try_into().unwrap()) as usize;
    let footer = bytes.split_off(end - metadata_len - 8);
    bytes.resize(bytes.len() + 64 * 1024, 0);
    bytes.extend(footer);
    bytes.into()
}

fn write_test_parquet(path: &std::path::Path, num_rgs: usize, rows_per_rg: usize) -> Schema {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]);

    let mut batches = Vec::with_capacity(num_rgs);
    for rg in 0..num_rgs {
        let mut ids = Vec::with_capacity(rows_per_rg);
        let mut keys = Vec::with_capacity(rows_per_rg);
        let mut vals = Vec::with_capacity(rows_per_rg);
        let mut tags = Vec::with_capacity(rows_per_rg);
        let mut payloads = Vec::with_capacity(rows_per_rg);

        for i in 0..rows_per_rg {
            let g = rg * rows_per_rg + i;
            ids.push(ScalarValue::Int64(g as i64));
            // Unsorted wide-span key across every RG (0..50_000) so zone maps don't prune RGs,
            // while key == 12_345 occurs ONLY once in RG 5 (i == 7).
            let k = if rg == 5 && i == 7 {
                12_345i64
            } else if i == 0 {
                0i64
            } else if i == 1 {
                50_000i64
            } else {
                let raw = ((g * 7919 + 13) % 49_999) as i64;
                if raw == 12_345 { 12_346 } else { raw }
            };
            keys.push(ScalarValue::Int64(k));
            vals.push(ScalarValue::Float64((g as f64) * 1.25));
            tags.push(ScalarValue::Utf8(format!("TAG_{:02}", g % 16)));
            payloads.push(ScalarValue::Utf8(format!(
                "PAYLOAD_RECORD_{g:08}_EXTRA_BYTES_FOR_BANDWIDTH_TEST_{:016x}",
                g.wrapping_mul(0x9e37_79b9)
            )));
        }

        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                Vector::from_scalars(&DataType::Float64, &vals).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
            ],
        )
        .unwrap();
        batches.push(batch);
    }

    write_parquet_file(path, &schema, &batches, rows_per_rg).unwrap();
    schema
}

fn collect_table_rows(
    src: &dyn TableSource,
    proj: Option<&[usize]>,
    filters: &[goose_ir::Expr],
    rfs: &[RuntimeFilter],
    morsel_size: usize,
) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(proj, filters, morsel_size)
                .with_runtime_filters(rfs),
        )
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 256).unwrap() {
            let compact = b.compact();
            for r in 0..compact.num_rows {
                rows.push(compact.get_row(r));
            }
        }
    }
    rows
}

fn scan_options(window: usize) -> ObjectStoreScanOptions {
    ObjectStoreScanOptions {
        io_concurrency: 4,
        prefetch_morsels: window,
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    }
}

fn scan_fixture(window: usize) -> (TestDir, Arc<dyn ObjectStore>, ParquetTableSource) {
    let dir = TestDir::new("parquet_scan");
    let path = dir.join("data.parquet");
    write_test_parquet(&path, 10, 500);
    let store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let source = ParquetTableSource::open_with_object_store(
        "t",
        vec![path],
        store.clone(),
        scan_options(window),
    )
    .unwrap();
    store.metrics().unwrap().reset();
    (dir, store, source)
}

#[test]
fn coalescing_reduces_gets_for_morsels_sharing_a_row_group() {
    let (dir, store, source) = scan_fixture(16);
    let local = ParquetTableSource::open("t", vec![dir.join("data.parquet")]).unwrap();
    let naive = source.with_object_store_options(ObjectStoreScanOptions {
        mode: ObjectStoreScanMode::NaiveSerial,
        ..scan_options(16)
    });

    // Split each of ten row groups across two morsels.
    let expected = collect_table_rows(&local, None, &[], &[], 250);
    assert_eq!(expected.len(), 5000);
    assert_eq!(collect_table_rows(&naive, None, &[], &[], 250), expected);
    let metrics = store.metrics().unwrap();
    let serial = metrics.snapshot().get_requests;
    metrics.reset();
    assert_eq!(collect_table_rows(&source, None, &[], &[], 250), expected);
    let coalesced = metrics.snapshot().get_requests;
    assert!(
        coalesced > 0 && coalesced * 4 <= serial,
        "{coalesced} coalesced vs {serial} serial GETs"
    );
}

#[test]
fn selective_scan_skips_payload_for_unmatched_row_groups() {
    let (_dir, store, source) = scan_fixture(16);
    let projection = Some(&[0, 2, 4][..]);
    let all = collect_table_rows(&source, projection, &[], &[], 500);
    assert_eq!(all.len(), 5000);
    let metrics = store.metrics().unwrap();
    let full = metrics.snapshot().bytes_transferred;
    metrics.reset();

    let rf = RuntimeFilter::from_i64_keys("key", &[12_345]).with_selectivity(0.00002);
    let filters = [col("key").eq(lit(12_345_i64))];
    let selected = collect_table_rows(&source, projection, &filters, &[rf], 500);
    // Only row 7 of group 5 matches, despite overlapping zone maps in all groups.
    assert_eq!(selected, &all[2507..2508]);
    assert_eq!(selected[0][0], ScalarValue::Int64(2507));
    let filtered = metrics.snapshot().bytes_transferred;
    assert!(
        filtered > 0 && filtered * 2 < full,
        "{filtered} filtered vs {full} full bytes"
    );
}

#[test]
fn reverse_consumption_outside_the_prefetch_window_preserves_every_row() {
    let (_dir, _store, source) = scan_fixture(2);
    let (morsels, _) = source
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(Some(&[0, 3]), &[], 500).with_runtime_filters(&[]),
        )
        .unwrap();
    assert_eq!(morsels.len(), 10);
    let mut ids = Vec::new();
    for morsel in morsels.into_iter().rev() {
        for batch in source.read_morsel(&morsel, 256).unwrap() {
            let batch = batch.compact();
            ids.extend((0..batch.num_rows).map(|r| batch.get_row(r)[0].clone()));
        }
    }
    let expected: Vec<_> = (0..10_i64)
        .rev()
        .flat_map(|g| g * 500..(g + 1) * 500)
        .map(ScalarValue::Int64)
        .collect();
    assert_eq!(ids, expected);
}

#[test]
fn dropping_remaining_morsels_cancels_a_pending_prefetch() {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = TestDir::new("limit_cancel");
    let path = dir.join("data.parquet");
    write_test_parquet(&path, 10, 500);
    let bytes = with_nonresident_pages(&path);
    let reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let offset = reader.metadata().row_group(1).column(0).byte_range().0;
    let (started, pending) = mpsc::channel();
    let store = Arc::new(CountingStore {
        objects: [(path.to_str().unwrap().to_owned(), bytes)].into(),
        stall: Some(StalledRead { offset, started }),
        ..Default::default()
    });
    let source =
        ParquetTableSource::open_with_object_store("t", vec![path], store.clone(), scan_options(2))
            .unwrap();
    let (morsels, _) = source
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(Some(&[0, 4]), &[], 500).with_runtime_filters(&[]),
        )
        .unwrap();
    assert_eq!(morsels.len(), 10);
    let batches = source.read_morsel(&morsels[0], 128).unwrap();
    assert_eq!(batches.iter().map(|b| b.active_rows()).sum::<usize>(), 500);
    let timeout = Duration::from_secs(5);
    let completion = pending
        .recv_timeout(timeout)
        .expect("second row group should be in flight");
    assert_eq!(completion.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(morsels);
    assert_eq!(
        completion.recv_timeout(timeout),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    // At most one replacement may enter the window after consuming the first morsel.
    assert!(store.scan_reads.lock().unwrap().len() <= 3);
}

struct StalledRead {
    offset: u64,
    started: mpsc::Sender<mpsc::Receiver<()>>,
}

#[derive(Default)]
struct CountingStore {
    stall: Option<StalledRead>,
    local: bool,
    scan_reads: std::sync::Mutex<Vec<(u64, Vec<ByteRange>)>>,
    objects: std::collections::HashMap<String, bytes::Bytes>,
    reads: std::sync::Mutex<Vec<(String, ByteRange)>>,
}

impl ObjectStore for CountingStore {
    fn supports_local_replay(&self) -> bool {
        self.local
    }

    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        planned_bytes: u64,
    ) -> goose_io::BoxFuture<'a, exn::Result<Vec<bytes::Bytes>, goose_io::IoError>> {
        self.scan_reads
            .lock()
            .unwrap()
            .push((planned_bytes, ranges.to_vec()));
        if let Some(stall) = &self.stall
            && ranges.iter().any(|range| range.start == stall.offset)
        {
            return Box::pin(async move {
                // The channel disconnects exactly when cancellation drops this future.
                let (_guard, completion) = mpsc::channel();
                stall.started.send(completion).unwrap();
                std::future::pending().await
            });
        }
        self.get_ranges_coalesced(key, ranges, opts)
    }

    fn file_len<'a>(
        &'a self,
        key: &'a str,
    ) -> goose_io::BoxFuture<'a, exn::Result<u64, goose_io::IoError>> {
        Box::pin(async move {
            self.objects
                .get(key)
                .map(|bytes| bytes.len() as u64)
                .ok_or_else(|| exn::Exn::new(goose_io::IoError::table_not_found("Object missing")))
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        Box::pin(async move {
            let range = ByteRange::new(start, len);
            self.reads.lock().unwrap().push((key.to_owned(), range));
            let bytes = self
                .objects
                .get(key)
                .ok_or_else(|| goose_io::IoError::table_not_found("Object missing"))?;
            let end = range
                .end()
                .filter(|end| *end <= bytes.len() as u64)
                .ok_or_else(|| goose_io::IoError::transport("Invalid range"))?;
            Ok(bytes.slice(start as usize..end as usize))
        })
    }
}

#[test]
fn selective_local_demand_reads_share_the_prefetch_cache_decision() {
    let dir = TestDir::new("demand_cache_decision");
    let path = dir.join("data.parquet");
    write_test_parquet(&path, 10, 500);
    let key = path.to_string_lossy().into_owned();
    let data = bytes::Bytes::from(std::fs::read(&path).unwrap());
    for local in [false, true] {
        let store = Arc::new(CountingStore {
            local,
            objects: [(key.clone(), data.clone())].into(),
            ..Default::default()
        });
        let backend: Arc<dyn ObjectStore> = store.clone();
        let (_, meta) = goose_io::load_parquet_metadata_from_store(&backend, &key).unwrap();
        let (offset, size) = meta.row_group(5).column(4).byte_range();
        let payload = ByteRange::new(offset, size as usize);
        let source = ParquetTableSource::open_with_object_store(
            "t",
            vec![path.clone()],
            backend,
            ObjectStoreScanOptions::default(),
        )
        .unwrap();
        let rows = collect_table_rows(
            &source,
            Some(&[0, 2, 4]),
            &[col("key").eq(lit(12_345_i64))],
            &[RuntimeFilter::from_i64_keys("key", &[12_345]).with_selectivity(0.00002)],
            500,
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], ScalarValue::Int64(2507));
        let requests = store.scan_reads.lock().unwrap();
        let planned = requests.first().unwrap().0;
        assert!(planned > 0);
        assert!(requests.iter().all(|(n, _)| *n == planned));
        assert_eq!(requests.iter().any(|(_, r)| r.contains(&payload)), local);
    }
}

#[test]
fn remote_boolean_fallback_reuses_footer_and_refetches_released_ticket() {
    let dir = TestDir::new("bool_fallback");
    let path = dir.join("bool.parquet");
    let key = path.to_string_lossy().into_owned();
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("unused", DataType::Utf8, false),
    ]));
    let values = vec![
        ScalarValue::Boolean(true),
        ScalarValue::Null(DataType::Boolean),
        ScalarValue::Boolean(false),
    ];
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Boolean, &values).unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("first".into()),
                    ScalarValue::Utf8("second".into()),
                    ScalarValue::Utf8("third".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    write_parquet_file(&path, &schema, &[batch], 3).unwrap();
    let bytes = with_nonresident_pages(&path);
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), bytes)].into(),
        ..Default::default()
    });
    drop(dir);
    assert!(!path.exists());

    let store_dyn: Arc<dyn ObjectStore> = store.clone();
    let (_, meta) = goose_io::load_parquet_metadata_from_store(&store_dyn, &key).unwrap();
    let (start, len) = meta.row_group(0).column(0).byte_range();
    let expected_read = (key.clone(), ByteRange::new(start, len as usize));
    for mode in [
        ObjectStoreScanMode::NaiveSerial,
        ObjectStoreScanMode::AsyncPrefetchCoalesced,
    ] {
        let source = ParquetTableSource::open_with_object_store(
            "remote",
            vec![path.clone()],
            store_dyn.clone(),
            ObjectStoreScanOptions {
                mode,
                prefetch_morsels: 1,
                io_concurrency: 1,
                ..Default::default()
            },
        )
        .unwrap();
        store.reads.lock().unwrap().clear();
        let (morsels, _) = source
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 3).with_runtime_filters(&[]),
            )
            .unwrap();
        assert_eq!(morsels.len(), 1);
        let duplicate = morsels[0].clone();
        for morsel in [&morsels[0], &duplicate] {
            let output: Vec<_> = source
                .read_morsel(morsel, 2)
                .unwrap()
                .iter()
                .flat_map(|batch| {
                    let rows = batch.compact();
                    (0..rows.num_rows).map(move |row| rows.get_row(row)[0].clone())
                })
                .collect();
            assert_eq!(output, values);
        }
        assert_eq!(
            *store.reads.lock().unwrap(),
            [expected_read.clone(), expected_read.clone()]
        );
    }
}

#[test]
fn local_and_remote_parquet_align_reordered_columns_and_fill_missing_values() {
    let dir = TestDir::new("reordered");
    let paths = [dir.join("a.parquet"), dir.join("b.parquet")];
    for (path, names) in paths
        .iter()
        .zip([&["left", "right"][..], &["right", "new_col", "left"][..]])
    {
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .map(|&name| Field::new(name, DataType::Int64, false))
                .collect(),
        ));
        let columns = names
            .iter()
            .enumerate()
            .map(|(index, _)| {
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(index as i64 + 1)])
                    .unwrap()
            })
            .collect();
        let batch = RowVector::new(Arc::clone(&schema), columns).unwrap();
        write_parquet_file(path, &schema, &[batch], 1).unwrap();
    }
    let local = ParquetTableSource::open("evolved", paths.to_vec()).unwrap();
    let store = Arc::new(CountingStore {
        objects: paths
            .iter()
            .map(|path| {
                (
                    path.to_string_lossy().into_owned(),
                    std::fs::read(path).unwrap().into(),
                )
            })
            .collect(),
        ..Default::default()
    });
    let remote = ParquetTableSource::open_with_object_store(
        "evolved",
        paths.to_vec(),
        store,
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    for source in [local, remote] {
        assert_eq!(source.schema().field(2).name, "new_col");
        assert!(source.schema().field(2).nullable);
        let collect = |filters: &[goose_ir::Expr]| {
            let (morsels, stats) = source
                .plan_morsels(goose_vector::ScanPlanRequest::new(
                    Some(&[2, 0, 1]),
                    filters,
                    32,
                ))
                .unwrap();
            let rows = morsels
                .iter()
                .flat_map(|m| source.read_morsel(m, 32).unwrap())
                .flat_map(|batch| {
                    let batch = batch.compact();
                    (0..batch.num_rows).map(move |row| batch.get_row(row))
                })
                .collect::<Vec<_>>();
            (rows, stats)
        };
        let first = vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
        ];
        let second = vec![
            ScalarValue::Int64(2),
            ScalarValue::Int64(3),
            ScalarValue::Int64(1),
        ];
        assert_eq!(collect(&[]).0, [first.clone(), second.clone()]);
        let is_null = goose_ir::Expr::IsNull(Box::new(col("new_col")));
        assert_eq!(collect(&[is_null]).0, [first]);
        let eq = col("new_col").eq(lit(2i64));
        let (rows, stats) = collect(&[eq]);
        assert_eq!(rows, [second]);
        assert_eq!(stats.pruned_files, 1);
    }
}

#[test]
fn projected_payload_windows_reuse_readers_and_stop_on_consumer_request() {
    let dir = TestDir::new("payload_windows");
    let path = dir.join("wide.parquet");
    write_test_parquet(&path, 1, 4096);
    let local = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
    let store = Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let remote = ParquetTableSource::open_with_object_store(
        "t",
        vec![path],
        store.clone(),
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    let filter = goose_ir::col("id").gt(goose_ir::lit(37_i64));
    let expected = collect_table_rows(
        &local,
        Some(&[0, 4]),
        std::slice::from_ref(&filter),
        &[],
        8192,
    );
    for src in [&local, &remote] {
        for stop in [false, true] {
            store.metrics().unwrap().reset();
            let (splits, _) = src
                .plan_morsels(
                    goose_vector::ScanPlanRequest::new(
                        Some(&[0, 4]),
                        std::slice::from_ref(&filter),
                        8192,
                    )
                    .with_runtime_filters(&[]),
                )
                .unwrap();
            let mut rows = Vec::new();
            let mut batches = 0;
            for m in splits {
                src.read_morsel_streaming(&m, 512, 2048, &mut |b| {
                    assert!(b.decoded_bytes() <= 2048);
                    batches += 1;
                    rows.extend((0..b.num_rows).map(|i| b.get_row(i)));
                    Ok(!stop)
                })
                .unwrap();
            }
            if stop {
                assert_eq!(batches, 1);
                assert_eq!(rows, expected[..rows.len()]);
            } else {
                assert!(batches > 50);
                assert_eq!(rows, expected);
            }
            assert!(store.metrics().unwrap().snapshot().get_requests < 12);
        }
    }
}

#[test]
fn indexed_parquet_scan_fetches_only_pages_containing_surviving_rows() {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("sparse_pages");
    let path = dir.join("indexed.parquet");
    let key = path.to_string_lossy().into_owned();
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 id; REQUIRED BYTE_ARRAY payload; }")
            .unwrap(),
    );
    let properties = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .build(),
    );
    let mut file =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, properties)
            .unwrap();
    let mut rg = file.next_row_group().unwrap();
    let mut ids = rg.next_column().unwrap().unwrap();
    let ColumnWriter::Int64ColumnWriter(writer) = ids.untyped() else {
        unreachable!()
    };
    writer
        .write_batch(&(0..256_i64).collect::<Vec<_>>(), None, None)
        .unwrap();
    ids.close().unwrap();
    let mut payload = rg.next_column().unwrap().unwrap();
    let ColumnWriter::ByteArrayColumnWriter(writer) = payload.untyped() else {
        unreachable!()
    };
    let values = (0..256)
        .map(|i| {
            let mut bytes = vec![i as u8; 1024];
            bytes[1023] = 255 - i as u8;
            ByteArray::from(bytes)
        })
        .collect::<Vec<_>>();
    writer.write_batch(&values, None, None).unwrap();
    payload.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();

    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let rg = reader.metadata().row_group(0);
    assert!(rg.column(0).column_index_range().is_some());
    assert!(rg.column(1).offset_index_range().is_some());
    let (payload_start, payload_bytes) = rg.column(1).byte_range();
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), std::fs::read(&path).unwrap().into())].into(),
        ..Default::default()
    });
    let remote = ParquetTableSource::open_keys_with_object_store(
        "indexed",
        vec![key],
        store.clone(),
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    let filter = col("id").eq(lit(5_i64)).or(col("id").eq(lit(252_i64)));
    for size in [256, 96] {
        store.reads.lock().unwrap().clear();
        let (morsels, _) = remote
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[1]),
                std::slice::from_ref(&filter),
                size,
            ))
            .unwrap();
        let cells = morsels
            .iter()
            .flat_map(|m| remote.read_morsel(m, 4).unwrap())
            .flat_map(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows).map(move |i| batch.get_row(i)[0].clone())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            cells,
            [
                ScalarValue::Binary(values[5].data().to_vec()),
                ScalarValue::Binary(values[252].data().to_vec()),
            ]
        );
        let reads = store.reads.lock().unwrap();
        assert!(!reads.is_empty());
        let transferred = reads.iter().map(|(_, range)| range.len).sum::<usize>() as u64;
        assert!(
            transferred * 2 < payload_bytes,
            "{reads:?}, {transferred} >= {payload_bytes}/2"
        );
        assert!(
            !reads.iter().any(|(_, range)| {
                let mid = payload_start + payload_bytes / 2;
                range.start <= mid && range.end().is_some_and(|end| mid < end)
            }),
            "{reads:?}"
        );
    }
}

fn write_two_key_dictionary(path: &std::path::Path, rows: usize, page_rows: usize, run: usize) {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema =
        Arc::new(parse_message_type("message root { REQUIRED BYTE_ARRAY code (UTF8); }").unwrap());
    let properties = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(page_rows)
            .build(),
    );
    let mut file =
        SerializedFileWriter::new(std::fs::File::create(path).unwrap(), schema, properties)
            .unwrap();
    let mut rg = file.next_row_group().unwrap();
    let mut column = rg.next_column().unwrap().unwrap();
    let ColumnWriter::ByteArrayColumnWriter(writer) = column.untyped() else {
        unreachable!()
    };
    let values = (0..rows)
        .map(|i| {
            ByteArray::from(if (i / run).is_multiple_of(2) {
                "alpha"
            } else {
                "zulu"
            })
        })
        .collect::<Vec<_>>();
    writer.write_batch(&values, None, None).unwrap();
    column.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();
}

#[test]
fn windowed_parquet_scan_retains_dictionary_across_callbacks() {
    let dir = TestDir::new("window_dictionary");
    let path = dir.join("dict.parquet");
    write_two_key_dictionary(&path, 8192, 512, 1);
    let source = ParquetTableSource::open("dict", vec![path]).unwrap();
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 8192))
        .unwrap();
    assert_eq!(splits.len(), 1);
    for stop in [false, true] {
        let mut count = 0;
        source
            .read_morsel_streaming(&splits[0], 128, 160 * 1024, &mut |batch| {
                assert!(batch.num_rows <= 128);
                assert!(matches!(batch.columns[0], Vector::Dictionary(_)));
                for i in 0..batch.num_rows {
                    let expected = if (count + i).is_multiple_of(2) {
                        "alpha"
                    } else {
                        "zulu"
                    };
                    assert_eq!(
                        batch.columns[0].get_scalar(i),
                        ScalarValue::Utf8(expected.into())
                    );
                }
                count += batch.num_rows;
                Ok(!stop)
            })
            .unwrap();
        assert_eq!(count, if stop { 128 } else { 8192 });
    }
}

#[test]
fn long_rle_page_uses_forward_reader_for_a_bounded_subrange() {
    let dir = TestDir::new("long_rle_subrange");
    let path = dir.join("long.parquet");
    write_two_key_dictionary(&path, 131072, 131072, 4096);
    let source = ParquetTableSource::open("dict", vec![path]).unwrap();
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 131072))
        .unwrap();
    let mut segment = splits[0]
        .downcast_custom::<goose_io::ParquetMorsel>()
        .unwrap()
        .clone();
    segment.start_row_in_rg = 4013;
    segment.num_rows = 8192;
    let mut row = segment.start_row_in_rg;
    source
        .read_morsel_streaming(
            &goose_io::IoMorsel::custom(segment),
            128,
            160 * 1024,
            &mut |batch| {
                assert!(matches!(batch.columns[0], Vector::Flat(_)));
                for i in 0..batch.num_rows {
                    let expected = if (row / 4096).is_multiple_of(2) {
                        "alpha"
                    } else {
                        "zulu"
                    };
                    assert_eq!(
                        batch.columns[0].get_scalar(i),
                        ScalarValue::Utf8(expected.into())
                    );
                    row += 1;
                }
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(row, 4013 + 8192);
}

#[test]
fn dictionary_first_probe_skips_all_data_pages_when_no_value_matches() {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = TestDir::new("dictionary_probe");
    let path = dir.join("dict.parquet");
    let key = path.to_string_lossy().into_owned();
    write_two_key_dictionary(&path, 8192, 512, 1);
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let col_meta = reader.metadata().row_group(0).column(0);
    let dict_start = col_meta.dictionary_page_offset().unwrap() as u64;
    let data_start = col_meta.data_page_offset() as u64;
    let (chunk_start, chunk_len) = col_meta.byte_range();
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), with_nonresident_pages(&path))].into(),
        ..Default::default()
    });
    let source = ParquetTableSource::open_keys_with_object_store(
        "dictionary",
        vec![key.clone()],
        store.clone(),
        ObjectStoreScanOptions {
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            coalesce: CoalesceOptions {
                max_gap_bytes: 0,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    store.reads.lock().unwrap().clear();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            &[col("code").eq(lit("missing"))],
            8192,
        ))
        .unwrap();
    // Planning can fetch out-of-footer page indexes. It must leave all
    // dictionary and data pages untouched until the morsel is pulled.
    {
        let mut reads = store.reads.lock().unwrap();
        assert!(reads
            .iter()
            .all(|(_, r)| r.start >= chunk_start + chunk_len || r.end().unwrap() <= chunk_start));
        reads.clear();
    }
    assert_eq!(morsels.len(), 1);
    assert!(source.read_morsel(&morsels[0], 128).unwrap().is_empty());
    assert_eq!(
        store.reads.lock().unwrap().as_slice(),
        [(
            key,
            ByteRange::new(dict_start, (data_start - dict_start) as usize)
        )]
    );
}

#[cfg(unix)]
#[test]
fn shared_local_snapshots_separate_tenants() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let dir = TestDir::new("tenant_snapshots");
    let path = dir.join("events.parquet");
    write_test_parquet(&path, 10, 500);
    let locations = [path.to_str().unwrap().to_owned()];
    let open = |id| {
        ParquetTableSource::open_shared_for_tenant(
            "events",
            &locations,
            Default::default(),
            false,
            goose_ir::TenantTag::new(id, 100).unwrap(),
        )
        .unwrap()
    };
    let first = open("one");
    assert!(!Arc::ptr_eq(&first, &open("two")));
    assert!(Arc::ptr_eq(&first, &open("one")));
}

#[test]
fn shared_object_admission_covers_footer_and_demand_reads() {
    use goose_ir::ErrorCode;
    use goose_ir::GlobalContext;
    use goose_ir::TenantTag;
    use goose_vector::QueryDeadline;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;

    let dir = TestDir::new("shared_object_admission");
    let path = dir.join("events.parquet");
    write_test_parquet(&path, 10, 500);
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let tenant = TenantTag::new("probe", 1).unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let open = || {
        ParquetTableSource::open_with_object_store(
            "t",
            vec![path.clone()],
            store.clone(),
            ObjectStoreScanOptions {
                tenant: tenant.clone(),
                mode: ObjectStoreScanMode::NaiveSerial,
                ..Default::default()
            },
        )
    };
    let table = open().unwrap();
    let (splits, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 256))
        .unwrap();
    let local = ParquetTableSource::open("local", vec![path.clone()]).unwrap();
    let (local_splits, _) = local
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 256))
        .unwrap();
    let slots = goose_io::test_utils::prefetch::global_io_semaphore();
    let counter = || {
        io.weighted_io
            .snapshot()
            .into_iter()
            .find(|x| x.tenant_id == "probe")
            .unwrap()
            .completed_ops
    };
    let before = counter();
    store.metrics().unwrap().reset();
    {
        let _slot = slots.try_acquire(1).unwrap();
        let expire = || QueryDeadline::after_ms(Some(100)).enter();
        let footer_error = {
            let _deadline = expire();
            open().err().map(|e| e.code)
        };
        let footer_ops = counter() - before;
        let data_error = {
            let _deadline = expire();
            table.read_morsel(&splits[0], 256).err().map(|e| e.code)
        };
        let backend_gets = store.metrics().unwrap().snapshot().get_requests;
        let batches = local.read_morsel(&local_splits[0], 256).unwrap();
        let local_rows: usize = batches.iter().map(|batch| batch.num_rows).sum();
        let spill = goose_io::DiskSpillRuntime::new(dir.path());
        let mut writer = spill.create_disk_spill_file("same_worker").unwrap();
        writer.write_batch(&batches[0]).unwrap();
        let run = writer.finish_disk().unwrap();
        assert_eq!(run.read_batch(0).unwrap().num_rows, batches[0].num_rows);
        assert_eq!(local_rows, 256);
        assert_eq!(
            (footer_error, data_error),
            (Some(ErrorCode::Cancelled), Some(ErrorCode::Cancelled))
        );
        assert_eq!(backend_gets, 0);
        assert_eq!(footer_ops, 0);
        assert_eq!(counter(), before);
    }
    let rows: usize = table
        .read_morsel(&splits[0], 256)
        .unwrap()
        .iter()
        .map(|v| v.num_rows)
        .sum();
    assert_eq!(rows, 256);
    assert_eq!(slots.available_permits(), 1);
}

#[test]
fn iceberg_prepares_snapshot_statistics_once_before_costing() {
    use datasketches::theta::ThetaSketchBuilder;
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::IcebergTableWriter;
    use serde_json::json;

    let tmp = TestDir::new("snapshot-statistics");
    let dir = tmp.canonicalize().unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let values = [
        ScalarValue::Int64(7),
        ScalarValue::Int64(9),
        ScalarValue::Int64(7),
        ScalarValue::Int64(9),
    ];
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[]).unwrap();

    let mut objects = std::collections::HashMap::new();
    let mut metadata = serde_json::Value::Null;
    for entry in std::fs::read_dir(dir.join("metadata")).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        if path.extension().is_some_and(|s| s == "json") {
            metadata = serde_json::from_slice(&bytes).unwrap();
        }
        objects.insert(path.to_str().unwrap().to_owned(), bytes::Bytes::from(bytes));
    }
    let snapshot = metadata["current-snapshot-id"].as_i64().unwrap();
    let id = metadata["schemas"][0]["fields"][0]["id"].as_i64().unwrap();
    let plain = dir.join("metadata/plain.json").to_str().unwrap().to_owned();
    objects.insert(
        plain.clone(),
        bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
    );

    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    sketch.update(7);
    sketch.update(9);
    let blob = sketch.compact(true).serialize();
    let declaration =
        json!({"type":"apache-datasketches-theta-v1","snapshot-id":snapshot,"fields":[id]});
    let key_for = |name: &str| dir.join("metadata").join(name).to_str().unwrap().to_owned();
    let mut add_file = |name: &str, footer_snapshot: i64| {
        let path = key_for(&format!("{name}.puffin"));
        let compressed = zstd::stream::encode_all(blob.as_slice(), 1).unwrap();
        let mut entry = declaration.clone();
        entry["snapshot-id"] = json!(footer_snapshot);
        entry["compression-codec"] = json!("zstd");
        entry["offset"] = json!(4);
        entry["length"] = json!(compressed.len());
        let json = serde_json::to_vec(&json!({"blobs":[entry]})).unwrap();
        let mut puffin = b"PFA1".to_vec();
        puffin.extend_from_slice(&compressed);
        let footer_start = puffin.len();
        puffin.extend_from_slice(b"PFA1");
        puffin.extend_from_slice(&json);
        puffin.extend_from_slice(&(json.len() as u32).to_le_bytes());
        puffin.extend_from_slice(&[0; 4]);
        puffin.extend_from_slice(b"PFA1");
        let file = json!({"snapshot-id":snapshot, "statistics-path":path,
            "file-size-in-bytes":puffin.len(),"file-footer-size-in-bytes":puffin.len()-footer_start,
            "blob-metadata":[declaration]});
        let mut stale = file.clone();
        stale["snapshot-id"] = json!(snapshot - 1);
        stale["statistics-path"] = json!("never-read.puffin");
        metadata["statistics"] = json!([stale, file]);
        let key = key_for(&format!("{name}.json"));
        objects.insert(path.clone(), bytes::Bytes::from(puffin));
        objects.insert(
            key.clone(),
            bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
        );
        (key, path)
    };
    let (stale_footer, stale_path) = add_file("stale-footer", snapshot - 1);
    let (key, path) = add_file("sketch", snapshot);
    metadata["statistics"][1]["statistics-path"] = json!("unavailable.puffin");
    let bad = key_for("bad.json");
    objects.insert(
        bad.clone(),
        bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
    );

    let store = Arc::new(CountingStore {
        objects,
        ..Default::default()
    });
    let open = |key: &str| {
        IcebergTableSource::open_with_store("t", key, None, store.clone(), Default::default())
            .unwrap()
    };
    let table = open(&key);
    assert!(table.column_stats("id").is_none());
    assert!(table.distinct_estimate("id").is_none());
    let list = metadata["snapshots"][0]["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap();
    let opened = store.reads.lock().unwrap().clone();
    assert!(opened.iter().all(|(k, _)| k == &key || k == list));
    {
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            table.prepare_statistics().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
    }
    assert_eq!(*store.reads.lock().unwrap(), opened);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| table.prepare_statistics().unwrap());
        }
    });
    let prepared = store.reads.lock().unwrap().clone();
    assert_eq!(prepared.iter().filter(|(k, _)| k == &path).count(), 3);
    assert_eq!(
        prepared
            .iter()
            .filter(|(k, _)| k.ends_with(".avro") && k != list)
            .count(),
        1
    );
    for _ in 0..64 {
        table.prepare_statistics().unwrap();
        assert_eq!(
            table.distinct_estimate("id"),
            Some(Estimate::Sketch {
                point: 2,
                interval: Some((2, 2)),
                source: Provenance::IcebergTheta { snapshot }
            })
        );
        assert_eq!(table.estimated_distinct_count("id"), Some(2));
        let bounds = table.column_stats("id").unwrap();
        assert_eq!(bounds.min_value, Some(ScalarValue::Int64(7)));
        assert_eq!(bounds.max_value, Some(ScalarValue::Int64(9)));
    }
    assert_eq!(*store.reads.lock().unwrap(), prepared);
    assert!(table.ignored_statistics().is_empty());
    let no_sketch = open(&plain);
    no_sketch.prepare_statistics().unwrap();
    assert_eq!(
        no_sketch.column_stats("id").unwrap().max_value,
        Some(ScalarValue::Int64(9))
    );
    assert!(matches!(
        no_sketch.distinct_estimate("id"),
        Some(Estimate::Upper { .. })
    ));
    let wrong_snapshot = open(&stale_footer);
    wrong_snapshot.prepare_statistics().unwrap();
    assert_eq!(
        wrong_snapshot.ignored_statistics(),
        ["puffin-missing-matching-blob"]
    );
    assert_eq!(
        wrong_snapshot.distinct_estimate("id"),
        no_sketch.distinct_estimate("id")
    );
    assert_eq!(
        store
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k == &stale_path)
            .count(),
        2
    );
    let unavailable = open(&bad);
    unavailable.prepare_statistics().unwrap();
    assert!(matches!(
        unavailable.distinct_estimate("id"),
        Some(Estimate::Upper { .. })
    ));
    assert_eq!(unavailable.ignored_statistics(), ["puffin-read-failed"]);
    assert!(
        store
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|(k, _)| !k.ends_with("never-read.puffin"))
    );
}
