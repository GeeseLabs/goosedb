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

//! Differential (`Fast ≡ Slow`) verification for Parquet direct-read delete-bitmap
//! half-open `range_cardinality` skipping across native morsels (`init_delete_active`),
//! fallback decoding (`EmitFallback` / `build_delete_selectivity`), and zero-column
//! `COUNT(*)` (`ZeroColumnCursor` / `build_delete_selectivity`).

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use goose_io::ParquetTableSource;
use goose_io::table_source::TableSource;
use goose_io::test_utils::parquet_reader::with_delete_positions;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_vector::ScanPlanRequest;
use parquet::basic::Compression;
use parquet::basic::GzipLevel;
use parquet::data_type::Int64Type;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

const NUM_ROW_GROUPS: usize = 4;
const ROWS_PER_RG: usize = 2_500;
const TOTAL_ROWS: usize = NUM_ROW_GROUPS * ROWS_PER_RG;

fn write_multi_rg_parquet(path: &Path, compression: Compression) {
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 id; REQUIRED INT64 bucket; }").unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(compression)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(512)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(path).unwrap(), schema, props).unwrap();
    for rg_idx in 0..NUM_ROW_GROUPS {
        let start = (rg_idx * ROWS_PER_RG) as i64;
        let ids: Vec<i64> = (start..start + ROWS_PER_RG as i64).collect();
        let buckets: Vec<i64> = ids.iter().map(|&id| id % 10).collect();
        let mut rg = writer.next_row_group().unwrap();
        {
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&ids, None, None)
                .unwrap();
            col.close().unwrap();
        }
        {
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&buckets, None, None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
    }
    writer.close().unwrap();
}

/// Scans all morsels with `delete_positions` applied and returns `(emitted_ids,
/// delete_free_morsels_with_selection)`.
fn scan_ids_with_deletes(
    src: &ParquetTableSource,
    filters: &[Expr],
    delete_positions: &[u64],
    morsel_rows: usize,
    batch_size: usize,
) -> (Vec<i64>, usize) {
    let del_lookup: BTreeSet<u64> = delete_positions.iter().copied().collect();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, filters, morsel_rows))
        .unwrap();
    let mut ids = Vec::new();
    let mut spurious_selection_on_delete_free_span = 0usize;

    for (morsel_idx, m) in morsels.into_iter().enumerate() {
        let masked = with_delete_positions(&m, delete_positions);
        let batches = src.read_morsel(&masked, batch_size).unwrap();
        // When no scan filter is present and the entire file has deletes strictly outside this
        // morsel's range, no delete selection bitmap should be allocated on emitted batches.
        if filters.is_empty() && !delete_positions.is_empty() {
            let rg_idx = morsel_idx / ROWS_PER_RG.div_ceil(morsel_rows);
            let local_morsel = morsel_idx % ROWS_PER_RG.div_ceil(morsel_rows);
            let span_start = (rg_idx * ROWS_PER_RG + local_morsel * morsel_rows) as u64;
            let span_end = ((rg_idx + 1) * ROWS_PER_RG)
                .min(rg_idx * ROWS_PER_RG + (local_morsel + 1) * morsel_rows)
                as u64;
            let span_has_delete = del_lookup.range(span_start..span_end).next().is_some();
            if !span_has_delete {
                for b in &batches {
                    if b.selection.is_some() {
                        spurious_selection_on_delete_free_span += 1;
                    }
                }
            }
        }
        for b in batches {
            let dense = b.compact();
            for r in 0..dense.num_rows {
                let ScalarValue::Int64(id) = dense.column(0).get_scalar(r) else {
                    panic!("expected Int64 id column");
                };
                ids.push(id);
            }
        }
    }
    (ids, spurious_selection_on_delete_free_span)
}

/// Scans zero-column `COUNT(*)` (`ZeroColumnCursor`) and returns `(row_count,
/// delete_free_batches_with_selection)`.
fn scan_zero_col_count_with_deletes(
    src: &ParquetTableSource,
    delete_positions: &[u64],
    morsel_rows: usize,
    batch_size: usize,
) -> (usize, usize) {
    let del_lookup: BTreeSet<u64> = delete_positions.iter().copied().collect();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(Some(&[]), &[], morsel_rows))
        .unwrap();
    let mut total = 0usize;
    let mut spurious_selection = 0usize;
    for (morsel_idx, m) in morsels.into_iter().enumerate() {
        let masked = with_delete_positions(&m, delete_positions);
        let batches = src.read_morsel(&masked, batch_size).unwrap();
        let rg_idx = morsel_idx / ROWS_PER_RG.div_ceil(morsel_rows);
        let local_morsel = morsel_idx % ROWS_PER_RG.div_ceil(morsel_rows);
        let span_start = (rg_idx * ROWS_PER_RG + local_morsel * morsel_rows) as u64;
        let span_end = ((rg_idx + 1) * ROWS_PER_RG)
            .min(rg_idx * ROWS_PER_RG + (local_morsel + 1) * morsel_rows)
            as u64;
        let span_has_delete = del_lookup.range(span_start..span_end).next().is_some();
        for b in batches {
            if !span_has_delete && b.selection.is_some() {
                spurious_selection += 1;
            }
            total += b.active_rows();
        }
    }
    (total, spurious_selection)
}

fn oracle_ids(delete_positions: &[u64], min_id: Option<i64>) -> Vec<i64> {
    let del: BTreeSet<u64> = delete_positions.iter().copied().collect();
    (0..TOTAL_ROWS as i64)
        .filter(|&id| !del.contains(&(id as u64)) && min_id.is_none_or(|lo| id >= lo))
        .collect()
}

fn seeded_20pct_deletes() -> Vec<u64> {
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut out = Vec::new();
    for pos in 0..TOTAL_ROWS as u64 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        if (state >> 32).is_multiple_of(5) {
            out.push(pos);
        }
    }
    out
}

#[test]
fn parquet_delete_range_skip_matches_oracle_across_native_fallback_and_zero_col() {
    let dir = tempfile::tempdir().unwrap();
    let native_path = dir.path().join("native_snappy.parquet");
    let fallback_path = dir.path().join("fallback_gzip.parquet");
    write_multi_rg_parquet(&native_path, Compression::SNAPPY);
    write_multi_rg_parquet(&fallback_path, Compression::GZIP(GzipLevel::default()));

    let native_src = ParquetTableSource::open("native", vec![native_path]).unwrap();
    let fallback_src = ParquetTableSource::open("fallback", vec![fallback_path]).unwrap();

    // Build all required corner & density cases.
    let mut cross_rg = Vec::new();
    cross_rg.extend(2_490u64..2_515); // straddles RG0 tail -> RG1 head
    cross_rg.extend(5_000u64..7_500); // entire RG2 deleted
    cross_rg.push((TOTAL_ROWS - 1) as u64); // last row of RG3

    let whole_morsel: Vec<u64> = (512u64..1_024).collect();
    let whole_file: Vec<u64> = (0..TOTAL_ROWS as u64).collect();
    let dense_strided: Vec<u64> = (0..TOTAL_ROWS as u64)
        .filter(|&p| p.is_multiple_of(5))
        .collect();
    let dense_random = seeded_20pct_deletes();

    let cases: Vec<(&str, Vec<u64>)> = vec![
        ("empty", vec![]),
        ("sparse_001pct_clustered_first_row", vec![0]),
        ("sparse_001pct_clustered_mid", vec![5_000]),
        ("sparse_001pct_scattered", vec![10, 2_510, 5_010, 7_510]),
        ("last_row_in_morsel_only", vec![511]),
        ("last_row_in_file_only", vec![(TOTAL_ROWS - 1) as u64]),
        ("half_open_boundary_exact_end", vec![512, 2_500, 7_500]),
        ("whole_morsel_deleted", whole_morsel),
        ("whole_file_deleted", whole_file),
        ("cross_rg_and_full_rg2", cross_rg),
        ("dense_20pct_strided", dense_strided),
        ("dense_20pct_seeded_random", dense_random),
        ("disjoint_out_of_range", vec![TOTAL_ROWS as u64, 999_999]),
    ];

    let morsel_rows = 512;
    let batch_size = 256;
    let filter = col("id").gte(Expr::Literal(ScalarValue::Int64(2_000)));

    for (name, deletes) in &cases {
        let expected_all = oracle_ids(deletes, None);
        let expected_filtered = oracle_ids(deletes, Some(2_000));

        // 1. Native morsel path (`init_delete_active`) — unfiltered & filtered.
        let (native_all, native_spurious) =
            scan_ids_with_deletes(&native_src, &[], deletes, morsel_rows, batch_size);
        assert_eq!(
            native_all, expected_all,
            "native unfiltered mismatch: {name}"
        );
        assert_eq!(
            native_spurious, 0,
            "native delete-free morsel unexpectedly allocated selection bitmap: {name}"
        );

        let (native_filt, _) = scan_ids_with_deletes(
            &native_src,
            std::slice::from_ref(&filter),
            deletes,
            morsel_rows,
            batch_size,
        );
        assert_eq!(
            native_filt, expected_filtered,
            "native filtered mismatch: {name}"
        );

        // 2. Fallback decoder path (`EmitFallback` -> `build_delete_selectivity`) — unfiltered &
        //    filtered.
        let (fb_all, fb_spurious) =
            scan_ids_with_deletes(&fallback_src, &[], deletes, morsel_rows, batch_size);
        assert_eq!(fb_all, expected_all, "fallback unfiltered mismatch: {name}");
        assert_eq!(
            fb_spurious, 0,
            "fallback delete-free morsel unexpectedly allocated selection bitmap: {name}"
        );

        let (fb_filt, _) = scan_ids_with_deletes(
            &fallback_src,
            std::slice::from_ref(&filter),
            deletes,
            morsel_rows,
            batch_size,
        );
        assert_eq!(
            fb_filt, expected_filtered,
            "fallback filtered mismatch: {name}"
        );

        // 3. Zero-column COUNT(*) path (`ZeroColumnCursor` -> `build_delete_selectivity`).
        let (zero_cnt, zero_spurious) =
            scan_zero_col_count_with_deletes(&native_src, deletes, morsel_rows, batch_size);
        assert_eq!(
            zero_cnt,
            expected_all.len(),
            "zero-column COUNT(*) mismatch: {name}"
        );
        assert_eq!(
            zero_spurious, 0,
            "zero-column delete-free morsel unexpectedly allocated selection bitmap: {name}"
        );
    }
}
