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

//! Mutate one storage component at a time. Only pristine decodes can supply paths or
//! offsets to the next decoder.

mod corrupt;
mod generator;
mod oracle;
mod queries;

use std::fs;
use std::sync::Arc;

use goose_io::IoError;
use goose_io::ParquetTableSource;
use goose_io::test_utils::parquet_reader::indexed_parquet;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
use goose_lakehouse::iceberg::read_puffin_deletion_vector;
use goose_lakehouse::test_utils::iceberg::manifest::parse_manifest_file_bytes;
use goose_lakehouse::test_utils::iceberg::manifest::parse_manifest_list_bytes;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;
pub use queries::ParquetFuzzReport;
pub use queries::parquet_layout_differential;
pub use queries::verify_parquet_file_seed;

use crate::ResultPolicy;
use crate::comparison::compare_rows;
use crate::fixtures::TestDir;
use crate::fuzz::Smoke;
use crate::fuzz::goose_file::seed_batch;

const ROWS: usize = 256;
const PAGE_ROWS: usize = 32;

fn batch() -> RowVector {
    let (schema, batch) = seed_batch(ROWS);
    let schema = Schema::new(vec![schema.field(0).clone(), schema.field(2).clone()]);
    RowVector::new(
        Arc::new(schema),
        vec![batch.column(0).clone(), batch.column(2).clone()],
    )
    .unwrap()
}

fn exercise<T>(
    smoke: Smoke,
    mut bytes: Vec<u8>,
    decode: impl Fn(&[u8]) -> exn::Result<T, IoError>,
) -> T {
    let pristine = decode(&bytes).expect("decode writer output");
    let mid = bytes.len() / 2;
    let _ = decode(&bytes[..mid]);
    bytes[mid] ^= 1;
    let _ = decode(&bytes);
    bytes[mid] ^= 1;
    smoke.run(&[bytes], |input| {
        let _ = decode(input);
    });
    pristine
}

/// Round-trip a v3 snapshot, both Avro manifest kinds and its deletion vector.
pub fn iceberg_v3(smoke: Smoke) {
    let table = TestDir::new("fuzz-v3");
    let batch = batch();
    let deleted = vec![0, 31, 32, 255];
    IcebergTableWriter::write_table_v3(
        &table,
        &batch.schema,
        std::slice::from_ref(&batch),
        None,
        ROWS,
        &[(0, deleted.clone())],
    )
    .unwrap();

    let json = fs::read(table.join("metadata/v1.metadata.json")).unwrap();
    let meta = exercise(smoke, json, |bytes| {
        let dir = TestDir::new("fuzz-metadata");
        let path = dir.join("metadata.json");
        fs::write(&path, bytes).unwrap();
        IcebergTableMetadata::load_from_file(&path)
    });
    assert_eq!(meta.format_version, 3);
    assert_eq!(meta.next_row_id, Some(ROWS as i64));
    let snapshot = meta.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snapshot.first_row_id, Some(0));
    assert_eq!(
        snapshot.added_rows,
        meta.next_row_id.map(|n| u64::try_from(n).unwrap())
    );

    let read = |uri: &str| fs::read(resolve_iceberg_path(&table, uri)).unwrap();
    let list = exercise(smoke.derive(1), read(&snapshot.manifest_list), |bytes| {
        parse_manifest_list_bytes(bytes, "list.avro")
    });
    assert_eq!(list.len(), 2);
    let mut files = Vec::new();
    for manifest in list {
        assert_eq!(manifest.added_snapshot_id, snapshot.snapshot_id);
        let bytes = read(&manifest.manifest_path);
        assert_eq!(manifest.manifest_length, bytes.len() as i64);
        let mut entries = exercise(smoke.derive(2 + manifest.content as u64), bytes, |bytes| {
            parse_manifest_file_bytes(bytes, "manifest.avro")
        });
        assert_eq!(entries.len(), 1);
        let entry = entries.pop().unwrap();
        assert_eq!(entry.data_file.content, manifest.content);
        assert_eq!(
            Some(entry.data_file.record_count),
            manifest.added_rows_count
        );
        files.push(entry.data_file);
    }
    files.sort_by_key(|file| file.content);
    let data = &files[0];
    let dv = &files[1];
    assert_eq!(data.record_count, ROWS as i64);
    assert_eq!(dv.file_format, "PUFFIN");
    assert_eq!(dv.referenced_data_file.as_ref(), Some(&data.file_path));
    assert_eq!(dv.record_count, deleted.len() as i64);
    let positions = exercise(smoke.derive(4), read(&dv.file_path), |bytes| {
        let dir = TestDir::new("fuzz-puffin");
        let path = dir.join("dv.puffin");
        fs::write(&path, bytes).unwrap();
        read_puffin_deletion_vector(
            &path,
            dv.content_offset.unwrap(),
            dv.content_size_in_bytes.unwrap(),
        )
    });
    assert_eq!(positions.iter().collect::<Vec<_>>(), deleted);
}

/// Force both column and offset index reads inside a single overlapping row group.
pub fn parquet_page_indexes(smoke: Smoke) {
    let (bytes, metadata) = indexed_parquet(&batch(), PAGE_ROWS);
    let (full, _) = scan(&bytes, &[]).unwrap();
    assert_eq!(full.len(), ROWS);
    let needle = 117_i64;
    let pruned = |bytes: &[u8]| scan(bytes, &[col("id").eq(lit(needle))]);
    let column = metadata.row_group(0).column(0);
    for range in [column.column_index_range(), column.offset_index_range()] {
        // Preserve the footer and page payloads while damaging each index in turn.
        let mut mutated = bytes.clone();
        let range = range.unwrap();
        mutated[range.start as usize] ^= 0xff;
        let _ = pruned(&mutated);
    }
    let (actual, planned) = exercise(smoke, bytes, pruned);
    assert_eq!(planned, PAGE_ROWS);
    let expected: Vec<_> = full
        .into_iter()
        .filter(|row| row[0] == ScalarValue::Int64(needle))
        .collect();
    assert_eq!(expected.len(), 1);
    compare_rows(&expected, &actual, &ResultPolicy::unordered())
        .unwrap_or_else(|err| panic!("{err}"));
}

fn scan(bytes: &[u8], filters: &[Expr]) -> exn::Result<(Vec<Vec<ScalarValue>>, usize), IoError> {
    let dir = TestDir::new("fuzz-parquet");
    let path = dir.join("data.parquet");
    fs::write(&path, bytes).unwrap();
    let source = ParquetTableSource::open("seed", vec![path])?;
    let (morsels, _) = source.plan_morsels(ScanPlanRequest::new(None, filters, PAGE_ROWS))?;
    let mut rows = Vec::new();
    let mut planned = 0usize;
    for morsel in morsels.iter().take(ROWS / PAGE_ROWS) {
        planned = planned.saturating_add(morsel.estimated_rows());
        for batch in source.read_morsel(morsel, PAGE_ROWS)? {
            rows.extend(batch.active_indices().map(|row| batch.get_row(row)));
        }
    }
    Ok((rows, planned))
}
