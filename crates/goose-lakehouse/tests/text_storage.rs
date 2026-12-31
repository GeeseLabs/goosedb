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

use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::TextFormat;
use goose_io::TextScanOptions;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::text_source::TextTableSourceTestExt;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::sink::DriverSinkWriter;
use goose_lakehouse::sink::SinkConfig;
use goose_lakehouse::sink::SinkFormat;
use goose_lakehouse::sink::commit_sink;
use goose_lakehouse::sink::staging_dir_for;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;

fn stage(config: &SinkConfig, schema: &Schema) -> goose_lakehouse::sink::DriverSinkOutcome {
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Int64(42), 3)],
    )
    .unwrap();
    let mut writer = DriverSinkWriter::new(
        config.clone(),
        schema.clone(),
        staging_dir_for(&config.target_path, "archive"),
        0,
        0,
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap()
}

fn check_frame(bytes: &[u8], format: &SinkFormat, gzip: bool, n: usize) {
    let mut decoded = String::new();
    if gzip {
        flate2::read::MultiGzDecoder::new(bytes)
            .read_to_string(&mut decoded)
            .unwrap();
    } else {
        zstd::stream::read::Decoder::new(bytes)
            .unwrap()
            .read_to_string(&mut decoded)
            .unwrap();
    }
    let expected = if *format == SinkFormat::Csv {
        format!("id\n{}", "42\n".repeat(n))
    } else {
        "{\"id\":42}\n".repeat(n)
    };
    assert_eq!(decoded, expected);
}

#[test]
fn compressed_text_files_report_encoded_size_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    for (format, ext) in [(SinkFormat::Csv, "csv"), (SinkFormat::Jsonl, "jsonl")] {
        for codec in ["gz", "zst"] {
            let path = dir.path().join(format!("data.{ext}.{codec}"));
            let config = SinkConfig {
                format: format.clone(),
                ..SinkConfig::new(&path)
            };
            assert!(config.is_single_file_target());
            let outcome = stage(&config, &schema);
            assert!(
                outcome.staged_files[0]
                    .relative_path
                    .ends_with(&format!(".{ext}.{codec}"))
            );
            let summary = commit_sink(&config, &schema, vec![outcome]).unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(summary.bytes_written, bytes.len() as u64);
            check_frame(&bytes, &format, codec == "gz", 6);
            let src = TextTableSource::open_paths("data", vec![path.clone()]).unwrap();
            let (splits, _) = src
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
                .unwrap();
            assert_eq!(splits.len(), 1);
            let batches = src.read_morsel(&splits[0], 16).unwrap();
            assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 6);
            let summary = commit_sink(&config, &schema, vec![]).unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(summary.bytes_written, bytes.len() as u64);
            check_frame(&bytes, &format, codec == "gz", 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compressed_upload_and_empty_remote_output_finish_their_frames() {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(s1::serve(
        s1::Config {
            bucket: "archive-test".into(),
            root: root.path().to_owned(),
            min_part_size: s1::DEFAULT_MIN_PART_SIZE,
            faults: Default::default(),
        },
        listener,
        Arc::new(s1::Stats::new()),
    ));
    tokio::task::spawn_blocking(move || {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        for (format, key) in [
            (SinkFormat::Csv, "rows.csv.zst"),
            (SinkFormat::Jsonl, "rows.jsonl.gz"),
        ] {
            let config = SinkConfig {
                format: format.clone(),
                credentials: StorageCredentials::from_properties(
                    "s3://archive-test",
                    [
                        ("s3.endpoint".into(), format!("http://{addr}")),
                        ("s3.region".into(), "us-east-1".into()),
                    ]
                    .into(),
                )
                .unwrap(),
                ..SinkConfig::new(format!("s3://archive-test/{key}"))
            };
            let outcome = stage(&config, &schema);
            let staged = outcome.staged_files[0]
                .remote_uri
                .as_deref()
                .unwrap()
                .strip_prefix("s3://archive-test/")
                .unwrap();
            let bytes = std::fs::read(root.path().join(staged)).unwrap();
            assert_eq!(outcome.bytes_written, bytes.len() as u64);
            check_frame(&bytes, &format, key.ends_with(".gz"), 6);

            let summary = commit_sink(&config, &schema, vec![]).unwrap();
            let bytes = std::fs::read(root.path().join(key)).unwrap();
            assert_eq!(summary.bytes_written, bytes.len() as u64);
            check_frame(&bytes, &format, key.ends_with(".gz"), 0);
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[test]
fn jsonl_word_boundaries_preserve_final_line_and_crlf() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.jsonl");
    let mut lines = String::new();
    for id in 0..16 {
        lines.push_str(&format!(r#"{{"id":{id},"s":"{}"}}"#, "x".repeat(id)));
        if id != 15 {
            lines.push_str(if id % 2 == 0 { "\r\n" } else { "\n" });
        }
    }
    std::fs::write(&path, lines).unwrap();
    let source = TextTableSource::open_paths("json", vec![path])
        .unwrap()
        .with_stripe_bytes(13);
    let id = source.schema().index_of("id").unwrap();
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[id]), &[], 16))
        .unwrap();
    let ids = splits
        .iter()
        .flat_map(|split| source.read_morsel(split, 1).unwrap())
        .map(|batch| batch.columns[0].get_scalar(0))
        .collect::<Vec<_>>();
    assert_eq!(ids, (0..16).map(ScalarValue::Int64).collect::<Vec<_>>());
}

struct Ranges {
    data: Bytes,
    lag: Duration,
    active: AtomicUsize,
    peak: AtomicUsize,
    requests: AtomicUsize,
    bytes: AtomicUsize,
}

impl ObjectStore for Ranges {
    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(self.data.len() as u64) })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(active, Ordering::Relaxed);
            if self.lag.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(self.lag).await;
            }
            self.active.fetch_sub(1, Ordering::Relaxed);
            self.requests.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(len, Ordering::Relaxed);
            Ok(self.data.slice(start as usize..start as usize + len))
        })
    }
}

fn remote(data: Vec<u8>, lag: Duration) -> (TextTableSource, Arc<Ranges>) {
    let options = TextScanOptions {
        delimiter: Some(b','),
        skip_leading_records: 1,
        sample_size: 1,
        ..Default::default()
    };
    let mut source = TextTableSource::open_input_bytes(
        "data",
        data.clone().into(),
        Some(TextFormat::Csv),
        options,
    )
    .unwrap();
    *source.stdin_mut() = None;
    source.set_first_file_key("s3://fixture/records.csv".into());
    let store = Arc::new(Ranges {
        data: data.into(),
        lag,
        active: Default::default(),
        peak: Default::default(),
        requests: Default::default(),
        bytes: Default::default(),
    });
    *source.store_mut() = Some(store.clone());
    (source, store)
}

#[test]
fn remote_chunks_preserve_quotes_crlf_and_leading_records() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    host.set_extension(Arc::new(
        goose_io::IoGlobalContext::default().with_io_concurrency(4),
    ));
    let _host = host.enter();
    let mut raw = Vec::from(&b"\xef\xbb\xbfskip\r\nid,note\r\n1,first\n2,\""[..]);
    raw.resize(2 << 20, b'a');
    raw.extend_from_slice(b"\ninside\"");
    raw.extend_from_slice(b"\r\n3,\"");
    raw.resize((4 << 20) - 1, b'b');
    raw.extend_from_slice(b"\"\"next\nline\"\r\n4,");
    raw.resize((6 << 20) - 1, b'c');
    raw.extend_from_slice(b"\r\n5,last");
    let (source, store) = remote(raw, Duration::ZERO);
    let source = source.with_stripe_bytes(5 << 20);
    let read = |split: &goose_vector::IoMorsel| {
        source
            .read_morsel(split, 16)
            .unwrap()
            .into_iter()
            .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.columns[0].get_scalar(i)))
    };
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 16))
        .unwrap();
    assert!(store.peak.load(Ordering::Relaxed) >= 2);
    let expected = (1..=5).map(ScalarValue::Int64).collect::<Vec<_>>();
    assert_eq!(splits.iter().flat_map(read).collect::<Vec<_>>(), expected);
    store.bytes.store(0, Ordering::Relaxed);
    let (ScanMorsels::Deferred(cursor), _) = source
        .plan_local_morsels(
            goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 1 << 20).with_drivers(4),
        )
        .unwrap()
    else {
        panic!("expected deferred input")
    };
    let mut rows = std::thread::scope(|scope| {
        let workers = (0..4)
            .map(|i| {
                let cursor = &cursor;
                scope.spawn(move || {
                    let mut rows = Vec::new();
                    while let Some((split, _)) = cursor.next(i, 16 << 20, &|| false).unwrap() {
                        rows.extend(read(&split));
                    }
                    rows
                })
            })
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    rows.sort_by_key(|id| match id {
        ScalarValue::Int64(n) => *n,
        other => panic!("unexpected id {other:?}"),
    });
    assert_eq!(rows, expected);
    assert_eq!(store.bytes.load(Ordering::Relaxed), store.data.len());
}

#[test]
fn remote_probe_rejects_oversize_records() {
    let mut raw = b"skip\nid,note\n1,ok\n2,\"".to_vec();
    raw.resize(17 << 20, b'x');
    raw.extend_from_slice(b"\"\n");
    let (source, _) = remote(raw, Duration::ZERO);
    let error = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 16))
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn remote_csv_errors_report_uri_and_physical_line_number_across_stripes() {
    // Line 1: skipped leading record
    // Line 2: header
    // Line 3-4: multiline quoted record
    // Line 5: ok record
    // Line 6: short row (only 1 column, expected 2)
    let raw = b"skip\nid,note\n1,\"line3\nline4\"\n2,ok\n3\n".to_vec();
    let (source, _) = remote(raw, Duration::ZERO);
    let source = source.with_stripe_bytes(10);
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 16))
        .unwrap();
    let err = splits
        .iter()
        .try_for_each(|split| source.read_morsel(split, 16).map(|_| ()))
        .unwrap_err();
    assert!(
        err.message.contains("s3://fixture/records.csv") && err.message.contains("at line 6"),
        "{err}"
    );
}

#[test]
#[ignore = "manual release measurement with simulated remote latency"]
fn bench_remote_csv_planning() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    host.set_extension(Arc::new(
        goose_io::IoGlobalContext::default().with_io_concurrency(4),
    ));
    let _host = host.enter();
    let mut data = b"skip\nid,note\n".to_vec();
    let row = b"1,\"a field spanning\ntwo physical lines and another long field\"\n";
    while data.len() + row.len() <= 32 << 20 {
        data.extend_from_slice(row);
    }
    let mut samples = Vec::new();
    for _ in 0..5 {
        let (source, store) = remote(data.clone(), Duration::from_millis(5));
        let start = fastant::Instant::now();
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
            .unwrap();
        let seconds = start.elapsed().as_secs_f64();
        assert_eq!(splits.len(), 2);
        samples.push(seconds);
        eprintln!(
            "bytes={} requests={} peak={} elapsed={seconds:.4}s",
            store.bytes.load(Ordering::Relaxed),
            store.requests.load(Ordering::Relaxed),
            store.peak.load(Ordering::Relaxed)
        );
    }
    samples.sort_by(f64::total_cmp);
    eprintln!(
        "median {:.1} MiB/s",
        data.len() as f64 / 1048576.0 / samples[2]
    );
}
