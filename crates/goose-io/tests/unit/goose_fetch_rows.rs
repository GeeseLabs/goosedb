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

use goose_io::credentials::StorageCredentials;
use goose_io::goose_db::GooseFile;
use goose_io::goose_db::GooseFileWriter;
use goose_io::goose_db::GooseWriteOptions;
use goose_io::table_source::RowDeleteMask;
use goose_io::table_source::SortedRowDeleteMask;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn build_mixed_batch(schema: &Arc<Schema>, start: i64, rows: usize) -> RowVector {
    let ids: Vec<ScalarValue> = (0..rows as i64)
        .map(|i| ScalarValue::Int64((start + i) * 7 + 13))
        .collect();
    let nullable_vals: Vec<ScalarValue> = (0..rows as i64)
        .map(|i| {
            if (start + i) % 19 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((start + i).wrapping_mul(1_000_003) % 500_000)
            }
        })
        .collect();
    let tags: Vec<ScalarValue> = (0..rows as i64)
        .map(|i| {
            if (start + i) % 23 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("tag-{}", (start + i) % 16))
            }
        })
        .collect();
    let payloads: Vec<ScalarValue> = (0..rows as i64)
        .map(|i| {
            if (start + i) % 31 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!(
                    "row-{:08}-val-{}-{}",
                    start + i,
                    ((start + i) * 31) % 997,
                    "abcdef0123456789".repeat(((start + i) as usize % 3) + 1)
                ))
            }
        })
        .collect();
    let floats: Vec<ScalarValue> = (0..rows as i64)
        .map(|i| ScalarValue::Float64((start + i) as f64 * 0.25 + 1.5))
        .collect();
    RowVector::new(
        Arc::clone(schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Int64, &nullable_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
            Vector::from_scalars(&DataType::Float64, &floats).unwrap(),
        ],
    )
    .unwrap()
}

#[test]
fn fetch_rows_matches_full_scan_for_uncompressed_subpage_and_zstd_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("metric", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
        Field::new("score", DataType::Float64, false),
    ]));
    // 2 stripes x 8,192 rows = 16,384 rows (4 pages of 4,096 rows total).
    let b0 = build_mixed_batch(&schema, 0, 8_192);
    let b1 = build_mixed_batch(&schema, 8_192, 8_192);
    let expected_row = |rid: u64| -> Vec<ScalarValue> {
        if rid < 8_192 {
            b0.get_row(rid as usize)
        } else {
            b1.get_row((rid - 8_192) as usize)
        }
    };
    let probe_ids: Vec<u64> = vec![0, 19, 63, 64, 4_095, 4_096, 8_191, 8_192, 12_300, 16_383];

    // 1. Default AlgebraicFirst / uncompressed pages (exercises sub-page tile/GOF1 reads).
    let path_auto = dir.path().join("auto.goose");
    let mut w = GooseFileWriter::create(
        &path_auto,
        &schema,
        GooseWriteOptions {
            stripe_rows: Some(8_192),
            compression: Some("none".to_owned()),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    w.write_batch(&b0).unwrap();
    w.write_batch(&b1).unwrap();
    w.finish().unwrap();

    let file_auto =
        GooseFile::open_location(&path_auto.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    let (fetched, bytes_read) = file_auto
        .fetch_rows_with_bytes(&probe_ids, &[0, 1, 2, 3, 4])
        .unwrap();
    assert_eq!(fetched.num_rows, probe_ids.len());
    for (out_i, &rid) in probe_ids.iter().enumerate() {
        assert_eq!(fetched.get_row(out_i), expected_row(rid), "row {rid}");
    }
    assert!(
        bytes_read < file_auto.file_bytes() / 2,
        "expected sub-page fetch ({bytes_read} B) << full file ({} B)",
        file_auto.file_bytes()
    );

    // Also verify remote ObjectStore fetch_rows parity.
    let raw_file = std::fs::read(&path_auto).unwrap();
    let remote =
        GooseFile::from_bytes("mem://bucket/auto.goose".to_owned(), raw_file.into()).unwrap();
    let remote_batch = remote.fetch_rows(&probe_ids, &[0, 3]).unwrap();
    assert_eq!(remote_batch.num_rows, probe_ids.len());
    for (out_i, &rid) in probe_ids.iter().enumerate() {
        let full = expected_row(rid);
        assert_eq!(
            remote_batch.get_row(out_i),
            vec![full[0].clone(), full[3].clone()]
        );
    }

    // 2. Explicit Zstd compression (exercises transparent full-page inflate fallback).
    let path_zstd = dir.path().join("zstd.goose");
    let mut wz = GooseFileWriter::create(
        &path_zstd,
        &schema,
        GooseWriteOptions {
            stripe_rows: Some(8_192),
            compression: Some("zstd".to_owned()),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    wz.write_batch(&b0).unwrap();
    wz.write_batch(&b1).unwrap();
    wz.finish().unwrap();

    let file_zstd =
        GooseFile::open_location(&path_zstd.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    let table_zstd = file_zstd.open_table("zstd_tbl");
    let zstd_batch = table_zstd.fetch_rows(&probe_ids, &[0, 1, 2, 3, 4]).unwrap();
    assert_eq!(zstd_batch.num_rows, probe_ids.len());
    for (out_i, &rid) in probe_ids.iter().enumerate() {
        assert_eq!(
            zstd_batch.get_row(out_i),
            expected_row(rid),
            "zstd row {rid}"
        );
    }
}

#[test]
fn row_delete_mask_tile_live_mask_handles_empty_partial_and_full_tiles() {
    let empty = SortedRowDeleteMask::default();
    assert_eq!(empty.tile_live_mask(0, 64), u64::MAX);
    assert_eq!(empty.tile_live_mask(0, 5), 0b1_1111);

    let partial = SortedRowDeleteMask::from_unsorted(vec![100, 102, 163]);
    let mask = partial.tile_live_mask(100, 64);
    assert_eq!(mask & (1 << 0), 0);
    assert_ne!(mask & (1 << 1), 0);
    assert_eq!(mask & (1 << 2), 0);
    assert_eq!(mask & (1 << 63), 0);
    assert_eq!(mask.count_ones(), 61);

    let all_del = SortedRowDeleteMask::from_unsorted((200..210).collect());
    assert_eq!(all_del.tile_live_mask(200, 10), 0);
}
