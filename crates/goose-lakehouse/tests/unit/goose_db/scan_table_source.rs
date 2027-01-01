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
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::goose_db::GooseFile;
use goose_lakehouse::goose_db::GooseFileWriter;
use goose_lakehouse::goose_db::GooseWriteOptions;
use goose_lakehouse::test_utils::goose_db::scan::table_source::*;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

const STRIPES: i64 = 4;
const WORKERS: usize = 2;

/// Workers that choose owners from the stripe listing read only the Bloom filters of their
/// own stripes, and together they plan every stripe exactly once.
#[test]
fn worker_stripe_owners_probe_only_their_own_bloom_filters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stripes.goose");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let opts = GooseWriteOptions {
        stripe_rows: Some(4_096),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(&path, &schema, opts).unwrap();
    // Stripe `s` holds `id = 8 * i + s`, so every zone map spans the same range.
    for s in 0..STRIPES {
        let ids: Vec<ScalarValue> = (0..4_096).map(|i| ScalarValue::Int64(8 * i + s)).collect();
        let column = Vector::from_scalars(&DataType::Int64, &ids).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
        writer.write_batch(&batch).unwrap();
    }
    writer.finish().unwrap();
    let file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(8 * 100 + 2)));

    let mut listings = Vec::new();
    let mut planned = Vec::new();
    let mut ids = Vec::new();
    let (mut total, mut pruned) = (0, 0);
    for worker in 0..WORKERS {
        let src = file.open_table("u");
        let blooms: Vec<u64> = (0..src.total_stripes())
            .map(|s| {
                let span = src.stripe_at(s).unwrap().column(0).unwrap().bloom_span();
                u64::from(span.expect("stripe Bloom filter").compressed_len)
            })
            .collect();
        assert_eq!(blooms.len(), STRIPES as usize);
        let mut owners = Vec::new();
        let mut owned_names = Vec::new();
        let before = src.scan_metrics().bytes_read;
        let (morsels, stats) = src
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, std::slice::from_ref(&filter), 4096)
                    .with_drivers(1),
                0,
                &mut |listed| {
                    listings.push(
                        listed
                            .iter()
                            .map(|&(name, bytes)| {
                                assert!(bytes > 0);
                                name.to_owned()
                            })
                            .collect::<Vec<_>>(),
                    );
                    owners = (0..listed.len()).map(|i| i % WORKERS == worker).collect();
                    owned_names = listed
                        .iter()
                        .zip(&owners)
                        .filter(|&(_, &own)| own)
                        .map(|(&(name, _), _)| name.to_owned())
                        .collect();
                    Some(owners.clone())
                },
            )
            .unwrap()
            .expect("the listing is assigned");
        let owned_blooms: u64 = blooms
            .iter()
            .zip(&owners)
            .filter(|&(_, &own)| own)
            .map(|(bytes, _)| bytes)
            .sum();
        assert_eq!(
            src.scan_metrics().bytes_read - before,
            owned_blooms,
            "worker {worker}"
        );
        total += stats.total_files;
        pruned += stats.pruned_files;
        for morsel in &morsels {
            let gm = morsel.downcast_custom::<GooseMorsel>().unwrap();
            let name = format!("{}#stripe={}", src.keys()[0], gm.stripe_id);
            assert!(owned_names.contains(&name), "worker {worker}: {name}");
            planned.push(gm.stripe_id);
            for batch in src.read_morsel(morsel, 4096).unwrap() {
                let batch = batch.compact();
                ids.extend((0..batch.num_rows).map(|row| batch.get_row(row)[0].clone()));
            }
        }
    }
    assert_eq!(listings.len(), WORKERS);
    assert!(listings.iter().all(|listing| *listing == listings[0]));
    assert_eq!(listings[0].len(), STRIPES as usize);
    // Only the stripe holding the value survives its Bloom filter, on its one owner.
    assert_eq!((total, pruned), (STRIPES as usize, STRIPES as usize - 1));
    assert_eq!(planned.len(), 1);
    assert_eq!(ids, vec![ScalarValue::Int64(802)]);
}

#[test]
fn sub_stripe_planned_bytes_conserve_non_divisible_stripe_total() {
    let total = 1_001_u64;
    let pages = 12_usize;
    let stride = 3_usize;
    let mut sum = 0_u64;
    let mut p_start = 0_usize;
    while p_start < pages {
        let p_end = (p_start + stride).min(pages);
        sum +=
            goose_io::ParquetMorsel::projected_range_bytes(total, pages, p_start, p_end - p_start);
        p_start = p_end;
    }
    assert_eq!(sum, total);

    // End-to-end check on an actual multi-page Goose stripe split across sub-morsels.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("split_bytes.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let rows = 64_000_usize;
    let ids: Vec<_> = (0..rows as i64).map(ScalarValue::Int64).collect();
    let notes: Vec<_> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("row-{i:06}-payload")))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &notes).unwrap(),
        ],
    )
    .unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        std::slice::from_ref(&batch),
        GooseWriteOptions::default(),
        goose_lakehouse::sink::SinkWriteMode::Overwrite,
    )
    .unwrap();
    let file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let src = file.open_table("split_bytes");
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 8_192).with_drivers(8))
        .unwrap();
    assert!(morsels.len() > 1, "expected sub-stripe split");
    let range_sum: u64 = morsels
        .iter()
        .map(|m| m.planned_scan_bytes().unwrap())
        .sum();
    assert_eq!(range_sum, stats.bytes_scanned);
}

#[test]
fn goose_table_source_exact_column_endpoints_and_split_sort_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("endpoints.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("short_s", DataType::Utf8, true),
        Field::new("long_s", DataType::Utf8, true),
    ]);
    let long_val = "x".repeat(80);
    let batch1 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("alpha".into()),
                    ScalarValue::Utf8("beta".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Utf8(long_val.clone()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let batch2 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("gamma".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Utf8("b".into()), ScalarValue::Utf8("c".into())],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let opts = GooseWriteOptions {
        stripe_rows: Some(2),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(&path, &schema, opts).unwrap();
    writer.write_batch(&batch1).unwrap();
    writer.write_batch(&batch2).unwrap();
    writer.finish().unwrap();

    let file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let src = file.open_table("endpoints");

    let no_interrupt = || Ok(());
    assert_eq!(
        src.exact_column_endpoints("id", &no_interrupt, &mut |_| true)
            .unwrap(),
        Some(goose_vector::ColumnEndpoints::Range {
            min: ScalarValue::Int64(10),
            max: ScalarValue::Int64(20),
        })
    );
    assert_eq!(
        src.exact_column_endpoints("short_s", &no_interrupt, &mut |_| true)
            .unwrap(),
        Some(goose_vector::ColumnEndpoints::Range {
            min: ScalarValue::Utf8("alpha".into()),
            max: ScalarValue::Utf8("gamma".into()),
        })
    );
    // Rejecting payload reservation suppresses string endpoints cleanly.
    assert_eq!(
        src.exact_column_endpoints("short_s", &no_interrupt, &mut |_| false)
            .unwrap(),
        None
    );
    // Strings > 64 B may have truncated bounds, so exact_column_endpoints stays conservative.
    assert_eq!(
        src.exact_column_endpoints("long_s", &no_interrupt, &mut |_| true)
            .unwrap(),
        None
    );

    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024).with_drivers(1))
        .unwrap();
    assert_eq!(morsels.len(), 2);
    let b0 = src
        .split_sort_bounds(&morsels[0], 0, &mut |_| true)
        .expect("stripe 0 id bounds");
    assert_eq!(
        b0.values,
        Some((ScalarValue::Int64(10), ScalarValue::Int64(20)))
    );
    assert!(!b0.may_contain_nulls);
    let b1 = src
        .split_sort_bounds(&morsels[1], 0, &mut |_| true)
        .expect("stripe 1 all-null id bounds");
    assert_eq!(b1.values, None);
    assert!(b1.may_contain_nulls);
    assert!(
        src.split_sort_bounds(&morsels[0], 1, &mut |_| false)
            .is_none()
    );
}
