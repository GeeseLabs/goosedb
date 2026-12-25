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

use goose_io::parquet_reader::ParquetTableSource;
use goose_io::table_source::TableSource;
use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
use goose_io::test_utils::stage_scan::IoStageScanPayload;
use goose_io::test_utils::stage_scan::ParquetStageFile;
use goose_io::test_utils::stage_scan::ParquetStageScan;
use goose_io::test_utils::stage_scan::WireSchema;
use goose_io::test_utils::stage_scan::decode_io_stage_scan;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

const FILES: i64 = 6;
const ROWS: i64 = 100;
const WORKERS: usize = 3;

/// Writes `ROWS` ids starting at `first` and returns the file's length.
fn write_ids(path: &std::path::Path, first: i64) -> u64 {
    write_groups(path, first, 1)
}

fn write_groups(path: &std::path::Path, first: i64, groups: i64) -> u64 {
    let schema = Arc::new(parse_message_type("message t { REQUIRED INT64 id; }").unwrap());
    let file = std::fs::File::create(path).unwrap();
    let props = Arc::new(WriterProperties::builder().build());
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    for offset in 0..groups {
        let first = first + offset * ROWS;
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<parquet::data_type::Int64Type>()
            .write_batch(&(first..first + ROWS).collect::<Vec<_>>(), None, None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
    std::fs::metadata(path).unwrap().len()
}

#[test]
fn fully_pruned_hive_stage_counts_each_file_once() {
    let scan = ParquetStageScan {
        hidden_virtual_cols: 0,
        physical_schema: WireSchema { fields: vec![] },
        hive_fields: vec![(&Field::new("year", DataType::Int64, false)).into()],
        files: vec![],
        pre_pruned_files: 3,
        fallback_rows_per_file: 0,
        fallback_bytes_per_file: 0,
    };
    let source = ParquetTableSource::from_stage_scan("t", scan, &[], Default::default()).unwrap();
    let filters = [goose_ir::col("year").eq(goose_ir::lit(2026_i64))];
    assert!(!source.partition_tests(&filters, &[]).is_empty());
    for predicates in [filters.as_slice(), &[]] {
        let (morsels, stats) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, predicates, 4096))
            .unwrap();
        assert!(morsels.is_empty());
        assert_eq!(stats.total_files, 3);
        assert_eq!(stats.pruned_files, 3);
    }
}

/// Workers that choose owners from a stage descriptor's listing read only the footers of
/// their own files, and together they read every row exactly once.
#[test]
fn worker_file_owners_open_only_their_own_footers() {
    let dir = tempfile::tempdir().unwrap();
    let files: Vec<(String, u64)> = (0..FILES)
        .map(|i| {
            let path = dir.path().join(format!("part-{i}.parquet"));
            let len = write_ids(&path, i * ROWS);
            (path.to_string_lossy().into_owned(), len)
        })
        .collect();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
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
                    file_rows: Some(ROWS as u64),
                    footer_blob_idx: None,
                })
                .collect(),
            // Skip the local descriptor cache so every file stays lazy.
            pre_pruned_files: 1,
            fallback_rows_per_file: 0,
            fallback_bytes_per_file: 0,
        };
        ParquetTableSource::from_stage_scan("t", scan, &[], Default::default()).unwrap()
    };

    // A file whose footer was never read keeps its recorded length and row count.
    let source = open();
    let encoded = source.encode_stage_source(&[]).unwrap().unwrap();
    let (IoStageScanPayload::Parquet(scan), blobs, _) = decode_io_stage_scan(&encoded).unwrap()
    else {
        panic!("expected a Parquet stage scan");
    };
    assert!(blobs.is_empty());
    let recorded: Vec<_> = scan
        .files
        .iter()
        .map(|f| (f.key.clone(), f.file_size, f.file_rows))
        .collect();
    let expected: Vec<_> = files
        .iter()
        .map(|(key, len)| (key.clone(), Some(*len), Some(ROWS as u64)))
        .collect();
    assert_eq!(recorded, expected);

    // A worker that declines the listing has read no footer.
    assert!(
        source
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, &[], 4096).with_drivers(4),
                0,
                &mut |_| None
            )
            .unwrap()
            .is_none()
    );
    assert!(
        source
            .lazy_files_ref()
            .iter()
            .all(|f| f.loaded.get().is_none())
    );

    let mut listings = Vec::new();
    let mut ids = Vec::new();
    let mut reported_files = 0;
    for worker in 0..WORKERS {
        let source = open();
        let mut owners = Vec::new();
        let (morsels, stats) = source
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, &[], 4096).with_drivers(4),
                0,
                &mut |listed| {
                    listings.push(
                        listed
                            .iter()
                            .map(|&(name, bytes)| (name.to_owned(), bytes))
                            .collect::<Vec<_>>(),
                    );
                    owners = (0..listed.len()).map(|i| i % WORKERS == worker).collect();
                    Some(owners.clone())
                },
            )
            .unwrap()
            .expect("the listing is assigned");
        let loaded: Vec<bool> = source
            .lazy_files_ref()
            .iter()
            .map(|f| f.loaded.get().is_some())
            .collect();
        assert_eq!(loaded, owners, "worker {worker}");
        reported_files += stats.total_files;
        for morsel in &morsels {
            for batch in source.read_morsel(morsel, 4096).unwrap() {
                let batch = batch.compact();
                ids.extend((0..batch.num_rows).map(|row| match batch.get_row(row)[0] {
                    ScalarValue::Int64(id) => id,
                    ref other => panic!("unexpected {other:?}"),
                }));
            }
        }
    }
    assert!(listings.iter().all(|listing| *listing == files));
    // Each listed file once, and the pre-pruned file once by the first file's owner.
    assert_eq!(reported_files, FILES as usize + 1);
    ids.sort_unstable();
    assert_eq!(ids, (0..FILES * ROWS).collect::<Vec<_>>());
}

#[test]
fn owned_lazy_groups_preserve_bounded_stride_and_parallelism() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.parquet");
    let size = write_groups(&path, 0, 4);
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let scan = ParquetStageScan {
        hidden_virtual_cols: 0,
        physical_schema: WireSchema::from(&schema),
        hive_fields: vec![],
        files: vec![ParquetStageFile {
            key: path.to_string_lossy().into_owned(),
            hive_values: vec![],
            file_size: Some(size),
            file_rows: None,
            footer_blob_idx: None,
        }],
        pre_pruned_files: 0,
        fallback_rows_per_file: 0,
        fallback_bytes_per_file: 0,
    };
    let source = ParquetTableSource::from_stage_scan("t", scan, &[], Default::default()).unwrap();
    let owned = |rows, drivers, filters: &[goose_ir::Expr]| {
        source
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, filters, rows).with_drivers(drivers),
                0,
                &mut |_| Some(vec![true]),
            )
            .unwrap()
            .unwrap()
            .0
    };
    let whole = owned(50, 2, &[]);
    assert_eq!(whole.len(), 4);
    let mut ids = Vec::new();
    for task in &whole {
        for batch in source.read_morsel(task, 32).unwrap() {
            let batch = batch.compact();
            ids.extend((0..batch.num_rows).map(|row| match batch.get_row(row)[0] {
                ScalarValue::Int64(id) => id,
                ref other => panic!("unexpected {other:?}"),
            }));
        }
    }
    assert_eq!(ids, (0..4 * ROWS).collect::<Vec<_>>());
    assert_eq!(owned(49, 2, &[]).len(), 12, "preserve the two-task bound");
    assert_eq!(owned(50, 3, &[]).len(), 8, "too few groups for the drivers");
    let filtered = [goose_ir::col("id").gte(goose_ir::lit(100_i64))];
    assert_eq!(
        owned(50, 2, &filtered).len(),
        6,
        "only three surviving groups"
    );
    let (shared, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 50).with_drivers(2))
        .unwrap();
    assert_eq!(shared.len(), 8, "preserve shared range ownership");
}
