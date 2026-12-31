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

use bytes::Bytes;
use goose_io::AdaptiveEncoderConfig;
use goose_io::AdaptiveParquetWriter;
use goose_io::CacheHint;
use goose_io::CacheSettings;
use goose_io::CachingObjectStore;
use goose_io::EncoderProfile;
use goose_io::LocalFileStore;
use goose_io::ObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::caching::CacheSettingsTestExt;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::sink::SinkWriteMode;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::TableSource;
use goose_vector::Vector;
use parquet::file::properties::ReaderProperties;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::file::serialized_reader::ReadOptionsBuilder;

#[test]
fn scan_l1_requires_room_for_a_complete_entry() {
    for block in [128 << 10, 256 << 10, 1 << 20] {
        let settings = CacheSettings {
            cache_block_bytes: block,
            cache_disk_bytes: 64 << 20,
            cache_l1_bytes: 4 << 20,
            cache_memory_bytes: 128 << 20,
            ..Default::default()
        };
        let (hot, scan) = settings.configs_for(2).unwrap();
        assert_eq!(hot.runtime().l1_capacity_bytes, settings.cache_l1_bytes);
        assert_eq!(scan.runtime().l1_capacity_bytes > 0, block == 128 << 10);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_scan_uses_memory_and_keeps_metadata_hot() {
    let dir = tempfile::tempdir().unwrap();
    let settings = CacheSettings {
        cache_disk_bytes: 64 << 20,
        cache_memory_bytes: 128 << 20,
        cache_l1_bytes: 4 << 20,
        ..Default::default()
    };
    let cache =
        CachingObjectStore::open(dir.path(), &settings, Arc::new(LocalFileStore::default()))
            .await
            .unwrap();
    let path = dir.path().join("data");
    let key = path.to_str().unwrap();
    let block = settings.cache_block_bytes;
    std::fs::write(&path, vec![42; block * 40]).unwrap();
    cache
        .get_with_hint(key, 0, 32, CacheHint::HotMetadata)
        .await
        .unwrap();
    for i in 1..40 {
        cache.get_range(key, (block * i) as u64, 32).await.unwrap();
        // Local scans may skip a fill when all publication slots are busy.
        // Finish each write so the final block is in L2 before the L1 warmup.
        cache.wait_for_scan_refills().await;
    }
    let offset = (block * 39) as u64;
    cache.get_range(key, offset, 32).await.unwrap();
    let before = cache.stats().unwrap();
    assert_eq!(
        cache.get_range(key, offset, 32).await.unwrap().as_ref(),
        &[42; 32]
    );
    cache
        .get_with_hint(key, 0, 32, CacheHint::HotMetadata)
        .await
        .unwrap();
    let after = cache.stats().unwrap();
    assert_eq!(after.l1_hits, before.l1_hits + 2);
    assert_eq!(after.l2_hits, before.l2_hits);
    assert!(after.managed_memory_bytes <= settings.cache_memory_bytes);
    cache.close_warm().await.unwrap();
}

fn batch(fields: Vec<(&str, DataType, Vec<ScalarValue>)>) -> RowVector {
    let schema = Schema::new(
        fields
            .iter()
            .map(|(name, ty, _)| Field::new(*name, ty.clone(), true))
            .collect(),
    );
    RowVector::new(
        Arc::new(schema),
        fields
            .into_iter()
            .map(|(_, ty, values)| Vector::from_scalars(&ty, &values).unwrap())
            .collect(),
    )
    .unwrap()
}

#[test]
fn profiles_write_searchable_blooms_only_for_distinct_keys() {
    let data = batch(vec![
        (
            "id",
            DataType::Int64,
            (0..1024).map(|i| ScalarValue::Int64(i ^ 1)).collect(),
        ),
        (
            "name",
            DataType::Utf8,
            (0..1024)
                .map(|i| ScalarValue::Utf8(format!("key-{i}")))
                .collect(),
        ),
        (
            "raw",
            DataType::Binary,
            (0i32..1024)
                .map(|i| ScalarValue::Binary(i.to_le_bytes().to_vec()))
                .collect(),
        ),
        (
            "flag",
            DataType::Int64,
            (0..1024).map(|i| ScalarValue::Int64(i % 2)).collect(),
        ),
        (
            "_row_id",
            DataType::Int64,
            (0..1024).map(ScalarValue::Int64).collect(),
        ),
    ]);
    for profile in [
        EncoderProfile::Balanced,
        EncoderProfile::CompactArchive,
        EncoderProfile::FastQuery,
    ] {
        let mut cfg = AdaptiveEncoderConfig::with_profile(profile);
        cfg.row_group_rows_override = Some(1024);
        let mut writer = AdaptiveParquetWriter::new_in_memory(
            &data.schema,
            cfg,
            Some(&[1, 2, 3, 4, goose_iceberg_spec::ROW_ID]),
        )
        .unwrap();
        writer.write_batch(&data).unwrap();
        let (bytes, _) = writer.finish_to_vec().unwrap();
        let opts = ReadOptionsBuilder::new()
            .with_reader_properties(
                ReaderProperties::builder()
                    .set_read_bloom_filter(true)
                    .build(),
            )
            .build();
        let file = SerializedFileReader::new_with_options(Bytes::from(bytes), opts).unwrap();
        let rg = file.get_row_group(0).unwrap();
        assert!(rg.get_column_bloom_filter(3).is_none());
        assert!(rg.get_column_bloom_filter(4).is_none());
        if profile == EncoderProfile::FastQuery {
            assert!(rg.get_column_bloom_filter(0).is_none());
            continue;
        }
        let ids = rg.get_column_bloom_filter(0).unwrap();
        assert!((0..1024i64).all(|i| ids.check(&i)));
        assert!((1024..2048i64).filter(|i| !ids.check(i)).count() > 900);
        assert!(rg.get_column_bloom_filter(1).unwrap().check("key-99"));
        assert!(
            rg.get_column_bloom_filter(2)
                .unwrap()
                .check(&99i32.to_le_bytes()[..])
        );
    }
}

#[test]
fn exact_bounds_and_nullable_constant_sum_read_only_page_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounds.goose");
    let n = 8192i64;
    let data = batch(vec![
        (
            "v",
            DataType::Int64,
            (0..n).map(|i| ScalarValue::Int64(i - 91)).collect(),
        ),
        (
            "k",
            DataType::Int64,
            (0..n)
                .map(|i| {
                    if i % 4 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(-7)
                    }
                })
                .collect(),
        ),
    ]);
    GooseFile::write_batches(
        &path,
        &data.schema,
        std::slice::from_ref(&data),
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let db =
        GooseFile::open_location(path.to_str().unwrap(), StorageCredentials::default()).unwrap();
    let read = |aggs: Vec<ScanAggSpec>, width: usize| {
        let src = db.open_table("t");
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[0, 1]),
                &[],
                n as usize,
            ))
            .unwrap();
        let schema = Arc::new(Schema::new(
            (0..width)
                .map(|i| Field::new(format!("p{i}"), DataType::Int64, true))
                .collect(),
        ));
        let mut values = Vec::new();
        for m in morsels {
            let pushed = m.with_pushed_aggregates(&aggs, schema.clone()).unwrap();
            let mut cursor = src
                .open_morsel_cursor(&pushed, 1024, usize::MAX)
                .unwrap()
                .unwrap();
            loop {
                match cursor.poll_next_batch().unwrap() {
                    MorselPoll::Done => break,
                    MorselPoll::PendingIo { .. } => panic!("local scan"),
                    MorselPoll::Batch(b) => {
                        values.extend(b.columns.iter().map(|v| v.get_scalar(0)))
                    }
                }
            }
        }
        (values, src.scan_metrics().bytes_read)
    };
    let count = |output_slot| ScanAggSpec {
        op: ScanAggOp::CountCol { output_slot },
        state_kind: ScanAggStateKind::CountI64,
    };
    let (counts, index_bytes) = read(vec![count(0), count(1)], 2);
    assert_eq!(
        counts,
        [ScalarValue::Int64(n), ScalarValue::Int64(n * 3 / 4)]
    );
    let bound = |op| ScanAggSpec {
        op,
        state_kind: ScanAggStateKind::MinMaxScalar {
            output_type: DataType::Int64,
        },
    };
    let sum = |output_slot| ScanAggSpec {
        op: ScanAggOp::SumCol { output_slot },
        state_kind: ScanAggStateKind::SignedIntSum2,
    };
    let (values, bytes) = read(
        vec![
            bound(ScanAggOp::MinCol { output_slot: 0 }),
            bound(ScanAggOp::MaxCol { output_slot: 0 }),
            sum(1),
        ],
        4,
    );
    assert_eq!(
        values,
        [-91, n - 92, -7 * n * 3 / 4, -1].map(ScalarValue::Int64)
    );
    assert_eq!(bytes, index_bytes);
    let (mixed, full) = read(
        vec![bound(ScanAggOp::MinCol { output_slot: 0 }), sum(0), sum(1)],
        5,
    );
    assert_eq!(
        mixed,
        [-91, n * (n - 1) / 2 - 91 * n, 0, -7 * n * 3 / 4, -1].map(ScalarValue::Int64)
    );
    assert!(full > index_bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_groups_commit_in_order_to_one_multipart_file() {
    use goose_lakehouse::sink::DriverSinkWriter;
    use goose_lakehouse::sink::SinkConfig;
    use goose_lakehouse::sink::SinkFormat;
    use goose_lakehouse::sink::staging_dir_for_location;
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(s1::Stats::new());
    let server = tokio::spawn(s1::serve(
        s1::Config {
            bucket: "fixture-bucket".into(),
            root: root.path().to_owned(),
            min_part_size: s1::DEFAULT_MIN_PART_SIZE,
            faults: s1::ReadFaults {
                write_bytes_per_second: 32 << 20,
                ..Default::default()
            },
        },
        listener,
        stats.clone(),
    ));
    let outcome = tokio::task::spawn_blocking(move || {
        let location = "s3://fixture-bucket/target.parquet";
        let mut config = SinkConfig::new(location);
        config.format = SinkFormat::Parquet;
        config.write_mode = SinkWriteMode::Overwrite;
        config.credentials = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            [
                ("s3.endpoint".into(), format!("http://{addr}")),
                ("s3.region".into(), "us-east-1".into()),
            ]
            .into(),
        )
        .unwrap();
        config.encoder.row_group_rows_override = Some(4096);
        config.encoder.compression_override = Some("UNCOMPRESSED".into());
        config
            .encoder
            .column_encodings
            .insert("payload".into(), "PLAIN".into());
        let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, false)]);
        let open = |run: &str| {
            DriverSinkWriter::new(
                config.clone(),
                schema.clone(),
                staging_dir_for_location(location, run),
                0,
                0,
            )
            .unwrap()
        };
        check_upload_reservations(&open, &schema);
        assert!(run_groups(open("cancel"), &schema, true).is_err());
        run_groups(open("groups"), &schema, false).unwrap()
    })
    .await
    .unwrap();
    server.abort();
    let counters = &stats.snapshot(None)["by_request_type"];
    assert_eq!(counters["multipart_complete"]["requests"], 1);
    assert_eq!(counters["upload_part"]["requests"], 3);
    let key = outcome.staged_files[0]
        .remote_uri
        .as_deref()
        .unwrap()
        .strip_prefix("s3://fixture-bucket/")
        .unwrap();
    let file = std::fs::File::open(root.path().join(key)).unwrap();
    assert_eq!(file.metadata().unwrap().len(), outcome.bytes_written);
    let reader = SerializedFileReader::new(file).unwrap();
    assert_eq!(reader.num_row_groups(), 2);
    for (i, expected) in b"ab".iter().copied().enumerate() {
        let col = reader.metadata().row_group(i).column(0);
        assert_eq!(
            col.statistics().unwrap().min_bytes_opt().unwrap()[0],
            expected
        );
    }
}

fn run_groups(
    mut writer: goose_lakehouse::sink::DriverSinkWriter,
    schema: &Schema,
    cancel: bool,
) -> exn::Result<goose_lakehouse::sink::DriverSinkOutcome, goose_io::IoError> {
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_vector::SinkDriverWriter;

    struct Ready(mpsc::Sender<()>);
    impl goose_vector::IoSignalWaker for Ready {
        fn wake(&self) {
            let _ = self.0.send(());
        }
    }
    thread_local! {
        static PARKED: std::cell::Cell<Option<mpsc::Sender<()>>> = const { std::cell::Cell::new(None) };
    }
    writer.set_io_wait(|signal, observed| {
        let (tx, rx) = mpsc::channel();
        if signal.subscribe(Arc::new(Ready(tx)), observed) {
            if let Some(parked) = PARKED.take() {
                let _ = parked.send(());
            }
            rx.recv_timeout(Duration::from_secs(10))
                .expect("driver wake");
        }
        Ok(())
    });
    let mut task = |s: &str| {
        let rows = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::new_constant(
                ScalarValue::Utf8(s.repeat(2304)),
                4096,
            )],
        )
        .unwrap();
        SinkDriverWriter::prepare_shared_batch(&mut writer, &rows)
            .unwrap()
            .expect("parallel row group")
    };
    let first = task("a");
    let second = task("b");
    std::thread::scope(|scope| {
        // The second driver must yield the only credit before the first can run.
        let (tx, rx) = mpsc::channel();
        let later = scope.spawn(move || {
            PARKED.set(Some(tx));
            second()
        });
        let yielded = rx.recv_timeout(Duration::from_secs(10));
        if cancel {
            drop(first);
        } else {
            first().unwrap();
        }
        assert_eq!(later.join().unwrap().is_err(), cancel);
        yielded.expect("out-of-order commit must yield");
    });
    writer.finish()
}

fn check_upload_reservations(
    open: &impl Fn(&str) -> goose_lakehouse::sink::DriverSinkWriter,
    schema: &Schema,
) {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::ErrorCode;
    use goose_vector::SinkDriverWriter;
    use goose_vector::SinkMemoryReservations;
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Utf8("x".into()), 1)],
    )
    .unwrap();
    for (name, target, limit, expected) in [
        ("small", 8, 32, 16),
        ("busy", 64, 32, 16),
        ("large", 64, 128, 48),
    ] {
        let mut writer = open(name);
        let peak = Arc::new(AtomicUsize::new(0));
        let charged = peak.clone();
        writer.set_memory_reservations(SinkMemoryReservations {
            target_work_bytes: target << 20,
            create: Arc::new(move || {
                let charged = charged.clone();
                Box::new(move |bytes| {
                    if bytes > limit << 20 {
                        exn::bail!(goose_io::IoError::new(
                            ErrorCode::MemoryLimitExceeded,
                            "test budget"
                        ));
                    }
                    charged.fetch_max(bytes, Ordering::Relaxed);
                    Ok(())
                })
            }),
        });
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap();
        assert_eq!(peak.load(Ordering::Relaxed), (expected << 20) + (64 << 10));
    }
}
