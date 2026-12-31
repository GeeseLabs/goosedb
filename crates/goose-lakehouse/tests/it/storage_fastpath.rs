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

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_schema::DataType as ArrowType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use bytes::Bytes;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_lakehouse::sink::DriverSinkWriter;
use goose_lakehouse::sink::SinkConfig;
use goose_lakehouse::sink::SinkFormat;
use goose_lakehouse::sink::staging_dir_for_location;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

#[derive(Debug, Default)]
struct Reads {
    bytes: usize,
    gets: usize,
    rounds: usize,
    pending: usize,
}

#[derive(Default)]
struct Store {
    files: HashMap<String, Bytes>,
    reads: Mutex<Reads>,
    spans: Mutex<Vec<(u64, u64)>>,
}

impl Store {
    fn load(&mut self, dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                self.load(&path);
            } else {
                self.files.insert(
                    path.to_str().unwrap().into(),
                    std::fs::read(path).unwrap().into(),
                );
            }
        }
    }

    fn file(&self, key: &str) -> &Bytes {
        &self.files[key.strip_prefix("file://").unwrap_or(key)]
    }
}

impl ObjectStore for Store {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { Ok(self.file(key).len() as u64) })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            if key.ends_with(".parquet") {
                self.spans.lock().unwrap().push((start, start + len as u64));
                {
                    let mut reads = self.reads.lock().unwrap();
                    reads.bytes += len;
                    reads.gets += 1;
                    reads.rounds += usize::from(reads.pending == 0);
                    reads.pending += 1;
                }
                // Concurrent GETs overlap for one poll. Serial reads start new rounds.
                tokio::task::yield_now().await;
                self.reads.lock().unwrap().pending -= 1;
            }
            Ok(self.file(key).slice(start as usize..start as usize + len))
        })
    }
}

const ROWS: usize = 16384;
const WIDTH: usize = 16;

fn selected(i: usize) -> bool {
    (1024..1056).contains(&i) || (12160..12192).contains(&i)
}

fn payload(i: usize) -> String {
    format!("value-{i:016}")
}

fn write_wide(path: &Path) -> Schema {
    let mut fields = vec![Field::new("k", DataType::Int64, false)];
    let mut arrow = vec![ArrowField::new("k", ArrowType::Int64, false)];
    // Every filter page straddles the needle, including those with no matches.
    let mut columns: Vec<ArrayRef> =
        vec![Arc::new(Int64Array::from_iter_values((0..ROWS).map(|i| {
            if selected(i) {
                42
            } else {
                (i % 2) as i64 * 100000
            }
        })))];
    for i in 0..WIDTH {
        let name = format!("v{i}");
        let (ty, native, data): (_, _, ArrayRef) = match i {
            0 => (
                ArrowType::Binary,
                DataType::Binary,
                Arc::new(BinaryArray::from_iter_values(
                    (0..ROWS).map(|r| r.to_le_bytes()),
                )),
            ),
            1 => (
                ArrowType::Utf8,
                DataType::Utf8,
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|r| payload(r % 31)),
                )),
            ),
            _ => (
                ArrowType::Utf8,
                DataType::Utf8,
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|r| payload(i * ROWS + r)),
                )),
            ),
        };
        fields.push(Field::new(&name, native, false));
        arrow.push(ArrowField::new(name, ty, false));
        columns.push(data);
    }
    let schema = Arc::new(ArrowSchema::new(arrow));
    let props = WriterProperties::builder()
        .set_column_bloom_filter_enabled("k".into(), true)
        .set_column_bloom_filter_max_ndv("k".into(), 32)
        .set_dictionary_enabled(false)
        .set_column_dictionary_enabled("v1".into(), true)
        .set_data_page_row_count_limit(256)
        .set_write_batch_size(256)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    writer
        .write(&RecordBatch::try_new(schema, columns).unwrap())
        .unwrap();
    writer.close().unwrap();
    Schema::new(fields)
}

#[test]
fn unordered_filter_fetches_sparse_payloads_in_one_round() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide.parquet");
    let schema = write_wide(&path);
    // Match the canonical file URIs in the manifest even when TMPDIR is a symlink.
    let table = dir.path().canonicalize().unwrap().join("ice");
    let file = IcebergStagedFile {
        staged_path: path.clone(),
        relative_name: "wide.parquet".into(),
        partition_values: Default::default(),
        rows_written: ROWS as u64,
        bytes_written: path.metadata().unwrap().len(),
        remote_uri: None,
        precomputed_stats: None,
    };
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[file],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    let mut store = Store::default();
    store.load(&table);
    let path = store
        .files
        .keys()
        .find(|k| k.ends_with(".parquet"))
        .unwrap()
        .clone();
    let metadata = store
        .files
        .keys()
        .find(|k| k.ends_with(".metadata.json"))
        .unwrap()
        .clone();
    let store = Arc::new(store);
    let projection: Vec<_> = (1..=WIDTH).collect();
    // The absent literal is inside every page's min/max. Only the on-disk
    // Bloom can exclude it. The runtime domain similarly spans the row group.
    let ice = IcebergTableSource::open_with_store(
        "t",
        &metadata,
        None,
        store.clone(),
        Default::default(),
    )
    .unwrap();
    let (morsels, stats) = ice
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("k").eq(lit(43i64))],
            ROWS,
        ))
        .unwrap();
    assert!(morsels.is_empty());
    assert_eq!(stats.pruned_row_groups, 1);
    // Use more keys than fit in the zone-map IN list, leaving the wide
    // min/max interval for file pruning and a hole at the row group.
    let domain = (-90..90)
        .map(|i| i * 1_000_000 + 500_000)
        .collect::<Vec<i64>>();
    let keys = goose_vector::runtime_filter::RuntimeFilter::from_i64_range(
        "k",
        domain[0],
        *domain.last().unwrap(),
        0.01,
    )
    .with_integer_bloom_budget(
        domain.iter().copied(),
        domain.len(),
        goose_vector::BloomFilter::metadata_key_bytes(domain.len(), domain.len()),
    )
    .unwrap();
    let (morsels, stats) = ice
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], ROWS).with_runtime_filters(&[keys]),
        )
        .unwrap();
    assert!(morsels.is_empty());
    assert_eq!(stats.pruned_row_groups, 1);
    *store.reads.lock().unwrap() = Reads::default();

    let scan = |iceberg, mode, window, indexed| {
        let opts = ObjectStoreScanOptions {
            mode,
            ..Default::default()
        };
        let source: Box<dyn TableSource> = if iceberg {
            Box::new(
                IcebergTableSource::open_with_store(
                    "t",
                    &metadata,
                    None,
                    store.clone(),
                    Default::default(),
                )
                .unwrap(),
            )
        } else {
            Box::new(
                ParquetTableSource::open_with_object_store(
                    "t",
                    vec![path.clone().into()],
                    store.clone(),
                    opts,
                )
                .unwrap(),
            )
        };
        let mut predicates = vec![col("k").eq(lit(42i64))];
        if indexed {
            // Exclude the first four pages without changing the 64 matches.
            // This exercises offsets supplied by the planner as well as late ones.
            predicates.push(col("v2").gt(lit(payload(2 * ROWS + 1023).as_str())));
        }
        let (morsels, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&projection),
                &predicates,
                ROWS,
            ))
            .unwrap();
        let mut expected = (0..ROWS).filter(|&i| selected(i));
        for morsel in &morsels {
            source
                .read_morsel_streaming(morsel, 128, window, &mut |batch| {
                    let batch = batch.compact();
                    for row in 0..batch.num_rows {
                        let i = expected.next().unwrap();
                        let values = batch.get_row(row);
                        assert_eq!(values[0], ScalarValue::Binary(i.to_le_bytes().to_vec()));
                        assert_eq!(values[1], ScalarValue::Utf8(payload(i % 31)));
                        for (col, value) in values.iter().enumerate().skip(2) {
                            assert_eq!(*value, ScalarValue::Utf8(payload(col * ROWS + i)));
                        }
                    }
                    Ok(true)
                })
                .unwrap();
        }
        assert_eq!(expected.next(), None);
        let reads = std::mem::take(&mut *store.reads.lock().unwrap());
        eprintln!("iceberg={iceberg}, indexed={indexed}, {mode:?}, window={window}, {reads:?}");
        reads
    };
    let baseline = scan(false, ObjectStoreScanMode::NaiveSerial, usize::MAX, false);
    for iceberg in [false, true] {
        for indexed in [false, true] {
            for window in [usize::MAX, 4096] {
                let sparse = scan(
                    iceberg,
                    ObjectStoreScanMode::AsyncPrefetchCoalesced,
                    window,
                    indexed,
                );
                assert!(sparse.bytes * 4 < baseline.bytes);
                assert!(sparse.rounds * if indexed { 2 } else { 3 } <= baseline.rounds);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn goose_upload_sends_parts_before_finish() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stats = Arc::new(s1::Stats::new());
    let server = tokio::spawn(s1::serve(
        s1::Config {
            bucket: "fixture-bucket".into(),
            root: dir.path().to_owned(),
            min_part_size: s1::DEFAULT_MIN_PART_SIZE,
            faults: Default::default(),
        },
        listener,
        stats.clone(),
    ));
    let outcome = tokio::task::spawn_blocking(move || {
        let location = "s3://fixture-bucket/output";
        let config = SinkConfig {
            format: SinkFormat::Goose,
            goose_options: Some(GooseWriteOptions {
                stripe_rows: Some(65536),
                ..Default::default()
            }),
            credentials: StorageCredentials::from_properties(
                "s3://fixture-bucket",
                HashMap::from([
                    ("s3.endpoint".into(), endpoint),
                    ("s3.region".into(), "us-east-1".into()),
                    ("s3.access-key-id".into(), "fixture".into()),
                    ("s3.secret-access-key".into(), "fixture".into()),
                ]),
            )
            .unwrap(),
            ..SinkConfig::new(location)
        };
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let stage = staging_dir_for_location(location, "upload");
        let mut writer = DriverSinkWriter::new(config, schema.clone(), stage, 0, 0).unwrap();
        let data = (0..65536i64)
            .map(|i| i.wrapping_mul(6364136223846793005))
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema),
            vec![Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&data),
                nulls: None,
            })],
        )
        .unwrap();
        for _ in 0..48 {
            writer.write_batch(&batch).unwrap();
        }
        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(5);
        let counts = loop {
            let counts = stats.snapshot(None)["by_request_type"].clone();
            if counts["upload_part"]["requests"].as_u64().unwrap_or(0) >= 1
                || fastant::Instant::now() >= deadline
            {
                break counts;
            }
            // Real loopback HTTP multipart upload against `s1`, whose `Stats` only
            // exposes polling snapshots; wait briefly for the in-flight part to land
            // before asserting `multipart_complete == 0` and calling `writer.finish()`.
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert!(
            counts["upload_part"]["requests"].as_u64().unwrap_or(0) >= 1,
            "{counts}"
        );
        assert_eq!(counts["multipart_complete"]["requests"], 0);
        let outcome = writer.finish().unwrap();
        assert_eq!(
            stats.snapshot(None)["by_request_type"]["multipart_complete"]["requests"],
            1
        );
        outcome
    })
    .await
    .unwrap();
    let path = dir
        .path()
        .join("output")
        .join(&outcome.staged_files[0].relative_path);
    let file = GooseFile::open_location(path.to_str().unwrap(), Default::default()).unwrap();
    assert_eq!(file.file_bytes(), outcome.bytes_written);
    assert_eq!(file.total_rows(), 48 * 65536);
    server.abort();
}

fn grouped_table(dense: bool) -> (ParquetTableSource, Arc<Store>, u64, u64) {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("k", ArrowType::Int64, false),
        ArrowField::new("v", ArrowType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(256)
        .set_write_batch_size(256)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values((0..ROWS).map(|row| {
                if (dense && row.is_multiple_of(2)) || (!dense && row == 1024) {
                    42
                } else if row % 4 == 1 {
                    0
                } else {
                    100_000
                }
            }))),
            Arc::new(Int64Array::from_iter_values(0..ROWS as i64)),
        ],
    )
    .unwrap();
    for _ in 0..8 {
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    let bytes = Bytes::from(writer.into_inner().unwrap());
    let reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let rg = reader.metadata().row_group(7);
    let start = rg.column(0).byte_range().0;
    let (payload, len) = rg.column(1).byte_range();
    let key = "groups.parquet".to_string();
    let store = Arc::new(Store {
        files: [(key.clone(), bytes)].into(),
        ..Default::default()
    });
    let table = ParquetTableSource::open_keys_with_object_store(
        "t",
        vec![key],
        store.clone(),
        ObjectStoreScanOptions {
            prefetch_morsels: 1,
            ..Default::default()
        },
    )
    .unwrap();
    (table, store, start, payload + len)
}

#[test]
fn duplicate_projection_of_a_page_filtered_column() {
    let (table, _, _, _) = grouped_table(false);
    let (morsels, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[1, 1]),
            &[col("v").eq(lit(1024i64))],
            ROWS,
        ))
        .unwrap();
    assert_eq!(morsels.len(), 8);
    for morsel in &morsels {
        let batch = table.read_morsel(morsel, 128).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].num_rows, 1);
        assert_eq!(batch[0].get_row(0), vec![ScalarValue::Int64(1024); 2]);
    }
}

#[test]
fn prefetch_after_warmup_follows_observed_page_selectivity() {
    // Both inputs have identical min/max and page bounds. By the last group
    // the scan has observed more than 65,536 rows with a one-slot lookahead.
    for dense in [false, true] {
        let (table, store, start, end) = grouped_table(dense);
        let (morsels, _) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[1]),
                &[col("k").eq(lit(42i64))],
                ROWS,
            ))
            .unwrap();
        assert_eq!(morsels.len(), 8);
        store.spans.lock().unwrap().clear();
        for morsel in &morsels {
            let batches = table.read_morsel(morsel, 1024).unwrap();
            let rows = batches.iter().map(|b| b.num_rows).sum::<usize>();
            assert_eq!(rows, if dense { ROWS / 2 } else { 1 });
        }
        let spans = store.spans.lock().unwrap();
        let merged = spans.iter().any(|&(s, e)| s <= start && e >= end);
        let bytes: u64 = spans
            .iter()
            .map(|&(s, e)| e.min(end).saturating_sub(s.max(start)))
            .sum();
        eprintln!(
            "dense={dense} final group bytes={bytes}/{} merged={merged}",
            end - start
        );
        assert_eq!(
            merged,
            dense,
            "last group reads {bytes} of {} bytes",
            end - start
        );
        if !dense {
            assert!(
                bytes * 3 < (end - start) * 2,
                "read {bytes} bytes including sparse payload"
            );
        }
    }
}
