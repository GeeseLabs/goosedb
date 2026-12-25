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

use std::io::Write;
use std::sync::Arc;

use goose_io::AvroTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ScalarValue;
use goose_vector::ScanMorsels;

const SYNC: &[u8; 16] = b"0123456789abcdef";
const SCHEMA: &str = r#"{"type":"record","name":"R","fields":[{"name":"value","type":"bytes"}]}"#;

fn long(out: &mut Vec<u8>, n: usize) {
    let mut v = (n as u64) << 1;
    while v >= 128 {
        out.push((v as u8) | 128);
        v >>= 7;
    }
    out.push(v as u8);
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    long(out, value.len());
    out.extend_from_slice(value);
}

fn header(schema: &str) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    long(&mut out, 2);
    bytes(&mut out, b"avro.schema");
    bytes(&mut out, schema.as_bytes());
    bytes(&mut out, b"padding");
    bytes(&mut out, &[0; 9000]);
    long(&mut out, 0);
    out.extend_from_slice(SYNC);
    out
}

fn block(out: &mut Vec<u8>, count: usize, payload: &[u8]) {
    long(out, count);
    bytes(out, payload);
    out.extend_from_slice(SYNC);
}

fn local(dir: &tempfile::TempDir, data: &[u8]) -> AvroTableSource {
    let path = dir.path().join("test.avro");
    std::fs::write(&path, data).unwrap();
    open(path)
}

fn open(path: std::path::PathBuf) -> AvroTableSource {
    AvroTableSource::open_locations(
        "test",
        vec![path.to_string_lossy().into_owned()],
        StorageCredentials::default(),
        false,
    )
    .unwrap()
}

#[test]
fn exact_offsets_ignore_embedded_markers_and_preserve_repeated_projection() {
    let dir = tempfile::tempdir().unwrap();
    let mut data = header(SCHEMA);
    for i in 0..12_u8 {
        let mut payload = Vec::new();
        bytes(&mut payload, SYNC);
        bytes(&mut payload, &[i]);
        block(&mut data, 2, &payload);
    }
    let source = local(&dir, &data);
    let (splits, stats) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0, 0]), &[], 2))
        .unwrap();
    assert_eq!(splits.len(), 12);
    assert_eq!(stats.total_row_groups, 12);
    assert_eq!(stats.bytes_scanned, data.len() as u64);
    for (i, split) in splits.iter().enumerate().rev() {
        let batches = source.read_morsel(split, 2).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].get_row(0),
            vec![ScalarValue::Binary(SYNC.to_vec()); 2]
        );
        assert_eq!(
            batches[0].get_row(1),
            vec![ScalarValue::Binary(vec![i as u8]); 2]
        );
    }
    assert!(
        source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[99]), &[], 1))
            .is_err()
    );
}

#[test]
fn early_stop_skips_later_corruption_but_full_scan_checks_every_marker() {
    let dir = tempfile::tempdir().unwrap();
    let mut data = header(SCHEMA);
    block(&mut data, 1, &[0]);
    block(&mut data, 1, &[0]);
    *data.last_mut().unwrap() ^= 1;
    let source = local(&dir, &data);
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 10))
        .unwrap();
    assert_eq!(splits.len(), 1);
    let mut rows = 0;
    source
        .read_morsel_streaming(&splits[0], 1, 32, &mut |batch| {
            rows += batch.num_rows;
            Ok(false)
        })
        .unwrap();
    assert_eq!(rows, 1);
    assert!(source.read_morsel(&splits[0], 1).is_err());
}

#[test]
fn zero_width_file_budget_applies_to_late_splits_read_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut data = header(r#"{"type":"record","name":"R","fields":[]}"#);
    for _ in 0..5 {
        block(&mut data, 1 << 20, &[]);
    }
    let source = local(&dir, &data);
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    assert_eq!(splits.len(), 5);
    let error = source.read_morsel(&splits[4], 4096).unwrap_err();
    assert!(error.to_string().contains("zero-width file"), "{error:?}");
}

fn repeated_blocks() -> Vec<u8> {
    let mut data = header(SCHEMA);
    for i in 0..1024_u32 {
        let mut value = vec![0; 1013];
        value[..4].copy_from_slice(&i.to_le_bytes());
        value[4..20].copy_from_slice(SYNC);
        let mut payload = vec![];
        bytes(&mut payload, &value);
        block(&mut data, 1, &payload);
    }
    data
}

fn check_windows(source: &AvroTableSource) {
    let (plan, _) = source
        .plan_local_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1).with_drivers(4))
        .unwrap();
    let ScanMorsels::Deferred(cursor) = plan else {
        panic!("expected deferred Avro windows");
    };
    let mut count = 0_u32;
    let mut windows = 0;
    while let Some((split, buffered)) = cursor.next(0, 256 * 1024, &|| false).unwrap() {
        assert!(buffered <= 128 * 1024);
        windows += 1;
        source
            .read_morsel_streaming(&split, 17, 256 * 1024, &mut |batch| {
                assert!(batch.num_rows <= 17);
                for row in 0..batch.num_rows {
                    let ScalarValue::Binary(value) = &batch.get_row(row)[0] else {
                        panic!("expected bytes");
                    };
                    assert_eq!(value[..4], count.to_le_bytes());
                    count += 1;
                }
                Ok(true)
            })
            .unwrap();
    }
    assert!(windows > 1);
    assert_eq!(count, 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_windows_batch_small_blocks_and_read_only_header_on_open() {
    let root = tempfile::tempdir().unwrap();
    let data = repeated_blocks();
    std::fs::write(root.path().join("records.avro"), &data).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(s1::Stats::new());
    let server = tokio::spawn(s1::serve(
        s1::Config {
            bucket: "fixture-bucket".into(),
            root: root.path().to_owned(),
            min_part_size: s1::DEFAULT_MIN_PART_SIZE,
            faults: Default::default(),
        },
        listener,
        stats.clone(),
    ));
    tokio::task::spawn_blocking(move || {
        let credentials = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            [
                ("s3.endpoint".into(), format!("http://{addr}")),
                ("s3.region".into(), "us-east-1".into()),
            ]
            .into(),
        )
        .unwrap();
        let source = AvroTableSource::open_locations(
            "remote",
            vec!["s3://fixture-bucket/records.avro".into()],
            credentials,
            false,
        )
        .unwrap();
        let total = |key: &str| {
            let snapshot = stats.snapshot(None);
            ["get", "range"]
                .iter()
                .map(|kind| {
                    snapshot["by_request_type"][*kind][key]
                        .as_u64()
                        .unwrap_or_default()
                })
                .sum::<u64>()
        };
        assert!(total("body_bytes") < 64 * 1024);
        check_windows(&source);
        assert!(total("requests") < 40);
        assert!(total("body_bytes") < data.len() as u64 + 128 * 1024);
    })
    .await
    .unwrap();
    server.abort();
}

#[test]
fn local_windows_cross_payloads_without_losing_records() {
    let dir = tempfile::tempdir().unwrap();
    check_windows(&local(&dir, &repeated_blocks()));
}

#[test]
#[ignore = "manual release throughput and peak memory benchmark"]
fn bench_avro_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bench.avro");
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(&header(SCHEMA)).unwrap();
    let mut payload = Vec::new();
    for _ in 0..1024 {
        bytes(&mut payload, &[1; 64]);
    }
    let mut framed = Vec::new();
    block(&mut framed, 1024, &payload);
    for _ in 0..1024 {
        file.write_all(&framed).unwrap();
    }
    drop(file);
    let size = std::fs::metadata(&path).unwrap().len();
    let start = fastant::Instant::now();
    let source = open(path);
    let (plan, _) = source
        .plan_local_morsels(goose_vector::ScanPlanRequest::new(None, &[], 32_768).with_drivers(4))
        .unwrap();
    let rows = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|driver| {
                let plan = &plan;
                let source = &source;
                scope.spawn(move || {
                    let mut count = 0;
                    let mut scan = |split: &goose_io::IoMorsel| {
                        source
                            .read_morsel_streaming(split, 1024, 8 << 20, &mut |batch| {
                                count += batch.num_rows;
                                Ok(true)
                            })
                            .unwrap();
                    };
                    match plan {
                        ScanMorsels::Fixed(splits) => {
                            for split in splits.iter().skip(driver).step_by(4) {
                                scan(split);
                            }
                        }
                        ScanMorsels::Deferred(cursor) => {
                            while let Some((split, _)) =
                                cursor.next(driver, 8 << 20, &|| false).unwrap()
                            {
                                scan(&split);
                            }
                        }
                    }
                    count
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .sum::<usize>()
    });
    assert_eq!(rows, 1024 * 1024);
    let elapsed = start.elapsed().as_secs_f64();
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let peak = status
        .lines()
        .find(|s| s.starts_with("VmHWM:"))
        .unwrap_or("RSS unavailable");
    eprintln!(
        "Avro {rows} rows in {elapsed:.3}s, {:.1} MiB/s, {peak}",
        size as f64 / 1048576.0 / elapsed
    );
}
