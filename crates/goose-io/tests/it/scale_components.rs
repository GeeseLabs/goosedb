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

//! Component checks that each IO structure keeps working once the number of files or threads
//! passes its former fixed limits. Every check counts work instead of timing it.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_io::BoxFuture;
use goose_io::Bytes;
use goose_io::IoError;
use goose_io::ObjectReadMetadata;
use goose_io::ObjectStore;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::caching::CacheSettings;
use goose_io::caching::CachingObjectStore;
use goose_io::pread::PreadFile;
use goose_io::spill::DiskSpillRuntime;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parquet::data_type::Int64Type;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

use crate::common::TestDir;

/// Versioned origin that counts metadata requests and grants 60-second version leases.
#[derive(Default)]
struct CountingStore {
    heads: AtomicU64,
}

impl ObjectStore for CountingStore {
    fn version_lease_ttl(&self, _: &str) -> Option<Duration> {
        Some(Duration::from_secs(60))
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { self.file_metadata(key).await.map(|meta| meta.length) })
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::Relaxed);
            Ok(ObjectReadMetadata {
                length: key.len() as u64,
                version: Some(7),
            })
        })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move { Ok(Bytes::from(vec![0; len])) })
    }
}

#[tokio::test]
async fn caching_store_version_leases_scale_past_4096_without_cliff_clear() {
    const FILES: usize = 5_000;
    let dir = TestDir::new("lease-scale");
    let settings = CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 2 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let inner = Arc::new(CountingStore::default());
    let store = CachingObjectStore::open(&dir.path().join("cache"), &settings, inner.clone())
        .await
        .unwrap();
    let keys: Vec<String> = (0..FILES)
        .map(|i| format!("s3://fixture/table/part-{i:05}.parquet"))
        .collect();
    for key in &keys {
        assert_eq!(store.file_len(key).await.unwrap(), key.len() as u64);
    }
    assert_eq!(inner.heads.load(Ordering::Relaxed), FILES as u64);
    for key in &keys {
        assert_eq!(store.file_len(key).await.unwrap(), key.len() as u64);
    }
    // Every second-pass lookup reuses its lease. Clearing the map at a 4,096-entry cap
    // re-fetched nearly the whole working set here.
    assert_eq!(inner.heads.load(Ordering::Relaxed), FILES as u64);
    store.close_warm().await.unwrap();
}

fn pattern(file: usize, offset: usize) -> u8 {
    (file.wrapping_mul(31) ^ offset.wrapping_mul(7)) as u8
}

fn int_batch(values: impl Iterator<Item = i64>) -> RowVector {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let values: Vec<ScalarValue> = values.map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    RowVector::new(schema, vec![column]).unwrap()
}

fn assert_dir_empty_or_missing(dir: &Path) {
    let leftover: Vec<_> = std::fs::read_dir(dir)
        .map(|entries| entries.map(|entry| entry.unwrap().path()).collect())
        .unwrap_or_default();
    assert!(leftover.is_empty(), "leftover files: {leftover:?}");
}

#[test]
fn fd_pool_and_disk_spill_runtime_scale_across_many_files_and_threads() {
    const FILES: usize = 64;
    const THREADS: usize = 16;
    const FILE_BYTES: usize = 4_096;
    const READ_BYTES: usize = 64;
    const BATCHES: usize = 4;
    const ROWS: usize = 256;
    let dir = TestDir::new("fd-spill-scale");

    // One descriptor per file, shared by every reader thread through cheap clones.
    let data_dir = dir.path().join("data");
    std::fs::create_dir(&data_dir).unwrap();
    let paths: Vec<_> = (0..FILES)
        .map(|file| {
            let path = data_dir.join(format!("{file:02}.bin"));
            let bytes: Vec<u8> = (0..FILE_BYTES).map(|at| pattern(file, at)).collect();
            std::fs::write(&path, bytes).unwrap();
            path
        })
        .collect();
    let handles: Vec<PreadFile> = paths.iter().map(|p| PreadFile::open(p).unwrap()).collect();
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let handles = &handles;
            scope.spawn(move || {
                let mut buf = [0u8; READ_BYTES];
                for round in 0..FILES {
                    let file = (thread + round) % FILES;
                    let start = (thread * READ_BYTES + round * 16) % (FILE_BYTES - READ_BYTES);
                    handles[file]
                        .clone()
                        .read_exact_at(start as u64, &mut buf)
                        .unwrap();
                    for (i, byte) in buf.iter().enumerate() {
                        assert_eq!(*byte, pattern(file, start + i));
                    }
                }
            });
        }
    });
    drop(handles);
    for path in &paths {
        std::fs::remove_file(path).unwrap();
    }
    assert_dir_empty_or_missing(&data_dir);

    // Readers of different spill files interleave on the runtime's shared descriptor slot.
    let spill_root = dir.path().join("spill");
    let runtime = DiskSpillRuntime::new(&spill_root);
    let value =
        |file: usize, batch: usize, row: usize| (file * 10_000 + batch * 1_000 + row) as i64;
    let readers: Vec<Box<dyn SpillFileReader>> = (0..FILES)
        .map(|file| {
            let mut writer = runtime.create_spill_file(&format!("run{file}")).unwrap();
            for batch in 0..BATCHES {
                writer
                    .write_batch(&int_batch((0..ROWS).map(|row| value(file, batch, row))))
                    .unwrap();
            }
            writer.finish().unwrap()
        })
        .collect();
    assert_eq!(runtime.files_created(), FILES as u64);
    assert!(runtime.live_bytes() > 0);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let readers = &readers;
            scope.spawn(move || {
                for round in 0..FILES {
                    let file = (thread * 4 + round) % FILES;
                    let batch = (thread + round) % BATCHES;
                    let rows = readers[file].read_batch(batch).unwrap();
                    assert_eq!(rows.num_rows, ROWS);
                    for row in [0, ROWS / 2, ROWS - 1] {
                        assert_eq!(
                            rows.get_row(row),
                            vec![ScalarValue::Int64(value(file, batch, row))]
                        );
                    }
                }
            });
        }
    });
    drop(readers);
    assert_eq!(runtime.live_bytes(), 0);
    drop(runtime);
    assert_dir_empty_or_missing(&spill_root);
}

#[test]
fn parquet_split_scan_tail_lookup_scales_across_many_files() {
    const FILES: usize = 192;
    const PAGE_ROWS: usize = 37;
    const ROWS: usize = PAGE_ROWS * 8;
    let dir = TestDir::new("split-tail-scale");
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .build(),
    );
    let schema = Arc::new(parse_message_type("message data { REQUIRED INT64 v; }").unwrap());
    let paths: Vec<_> = (0..FILES)
        .map(|file| {
            let path = dir.path().join(format!("part-{file:03}.parquet"));
            let mut writer = SerializedFileWriter::new(
                File::create(&path).unwrap(),
                schema.clone(),
                props.clone(),
            )
            .unwrap();
            let mut group = writer.next_row_group().unwrap();
            let mut column = group.next_column().unwrap().unwrap();
            let values: Vec<i64> = (0..ROWS).map(|row| (file * ROWS + row) as i64).collect();
            column
                .typed::<Int64Type>()
                .write_batch(&values, None, None)
                .unwrap();
            column.close().unwrap();
            group.close().unwrap();
            writer.close().unwrap();
            path
        })
        .collect();
    let table = ParquetTableSource::open("t", paths).unwrap();
    let (mut pending, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1 << 20))
        .unwrap();
    assert!(pending.len() >= FILES, "{} morsels", pending.len());
    let mut leaves = Vec::new();
    let mut splits = 0usize;
    while let Some(morsel) = pending.pop() {
        match table.split_scan_tail(&morsel, PAGE_ROWS).unwrap() {
            Some((head, tail)) => {
                splits += 1;
                pending.push(tail);
                pending.push(head);
            }
            None => leaves.push(morsel),
        }
    }
    // Each eight-page file bisects down to single pages.
    assert_eq!(splits, FILES * 7);
    let mut values: Vec<i64> = leaves
        .iter()
        .flat_map(|leaf| table.read_morsel(leaf, ROWS).unwrap())
        .flat_map(|batch| {
            (0..batch.num_rows)
                .map(|row| match batch.column(0).get_scalar(row) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected value {other:?}"),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    values.sort_unstable();
    assert!(values.iter().copied().eq(0..(FILES * ROWS) as i64));
}
