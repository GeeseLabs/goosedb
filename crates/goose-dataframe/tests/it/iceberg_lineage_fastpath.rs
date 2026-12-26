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

//! Black-box differential IT for `GEESE-49`: Iceberg v3 Parquet files rewritten by `OPTIMIZE`
//! or CoW DML carry trailing physical `_row_id` / `_last_updated_sequence_number` columns and
//! must remain on the native `ParquetMorsel` fast path for standard table queries while
//! matching pre-compaction scans and explicit `IcebergAdaptedMorsel` scans bit-for-bit.

use std::collections::BTreeMap;
use std::path::Path;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::IcebergTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ScalarValue;
use goose_vector::ScanPlanRequest;

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected SqlOutput::Rows for {sql}");
    };
    let mut rows = Vec::new();
    for b in batches {
        let dense = b.compact();
        for r in 0..dense.num_rows {
            rows.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
        }
    }
    rows
}

fn read_via_adapted_oracle(loc: &Path) -> (Vec<Vec<ScalarValue>>, BTreeMap<i64, i64>) {
    // Requesting `_row_id` forces `is_identity = false` (`IcebergAdaptedMorsel`), giving an
    // independent slow-path oracle over the exact same on-disk Iceberg v3 snapshot.
    let src = IcebergTableSource::open_location(
        "t",
        &loc.to_string_lossy(),
        None,
        StorageCredentials::default(),
    )
    .unwrap()
    .with_row_locator_and_lineage_columns("__file", "__pos", "__rid")
    .unwrap();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, &[], 512))
        .unwrap();
    assert!(!morsels.is_empty());
    for m in &morsels {
        assert!(
            format!("{m:?}").contains("IcebergAdaptedMorsel"),
            "explicit lineage scan must route through IcebergAdaptedMorsel, got {m:?}"
        );
    }
    let mut rows = Vec::new();
    let mut row_ids = BTreeMap::new();
    for m in morsels {
        for batch in src.read_morsel(&m, 512).unwrap() {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                let row: Vec<ScalarValue> =
                    (0..4).map(|c| dense.columns[c].get_scalar(r)).collect();
                let ScalarValue::Int64(id) = row[0] else {
                    panic!("expected Int64 id");
                };
                let ScalarValue::Int64(rid) = dense.columns[6].get_scalar(r) else {
                    panic!("expected non-null _row_id");
                };
                row_ids.insert(id, rid);
                rows.push(row);
            }
        }
    }
    rows.sort_by_key(|row| match row[0] {
        ScalarValue::Int64(id) => id,
        _ => unreachable!(),
    });
    (rows, row_ids)
}

fn assert_all_morsels_are_parquet_fast_path(loc: &Path, projection: Option<&[usize]>) {
    let src = IcebergTableSource::open_location(
        "t",
        &loc.to_string_lossy(),
        None,
        StorageCredentials::default(),
    )
    .unwrap();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(projection, &[], 512))
        .unwrap();
    assert!(!morsels.is_empty(), "expected non-empty planned morsels");
    for m in &morsels {
        let dbg = format!("{m:?}");
        assert!(
            dbg.contains("ParquetMorsel") && !dbg.contains("IcebergAdaptedMorsel"),
            "post-rewrite Iceberg v3 file must stay on ParquetMorsel fast path, got: {dbg}"
        );
    }
}

#[test]
fn iceberg_v3_post_optimize_and_cow_stay_on_parquet_morsel_fast_path_and_match_oracle() {
    let dir = tempfile::tempdir().unwrap();
    let loc = dir.path().join("v3_fastpath_tbl");
    let mut ctx = SessionContext::new();

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE t (id BIGINT NOT NULL, part INT NOT NULL, category INT NOT NULL, amount DOUBLE NOT NULL) \
         USING ICEBERG PARTITION BY (part) LOCATION '{}'",
        loc.display()
    ))
    .unwrap();

    // Write 2 files per partition across 4 partitions (2,000 rows total).
    ctx.execute_etl_sql(
        "INSERT INTO t \
         SELECT i AS id, CAST(i % 4 AS INT) AS part, CAST(i % 8 AS INT) AS category, \
                CAST(i % 100 AS DOUBLE) * 0.5 AS amount \
         FROM range(0, 1000) r(i)",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO t \
         SELECT i AS id, CAST(i % 4 AS INT) AS part, CAST(i % 8 AS INT) AS category, \
                CAST(i % 100 AS DOUBLE) * 0.5 AS amount \
         FROM range(1000, 2000) r(i)",
    )
    .unwrap();

    // 1% sparse MoR delete -> Puffin DV; snapshot Pre-OPTIMIZE results and `_row_id`s.
    ctx.execute_etl_sql("DELETE FROM t WHERE id % 100 = 0")
        .unwrap();

    let pre_count = query_rows(&mut ctx, "SELECT COUNT(*) FROM t");
    let pre_full = query_rows(&mut ctx, "SELECT COUNT(*), SUM(amount) FROM t");
    let pre_subset = query_rows(&mut ctx, "SELECT id, amount FROM t ORDER BY id");
    let pre_agg = query_rows(
        &mut ctx,
        "SELECT category, COUNT(*), SUM(amount) FROM t GROUP BY category ORDER BY category",
    );
    let pre_filtered = query_rows(
        &mut ctx,
        "SELECT id, amount FROM t WHERE id >= 500 AND category = 3 ORDER BY id",
    );
    let pre_all = query_rows(&mut ctx, "SELECT * FROM t ORDER BY id");
    let (pre_adapted_all, pre_row_ids) = read_via_adapted_oracle(&loc);
    assert_eq!(pre_all, pre_adapted_all);

    // 1. OPTIMIZE TABLE rewrites files with trailing physical `_row_id` &
    //    `_last_updated_sequence_number`.
    ctx.execute_etl_sql("OPTIMIZE TABLE t").unwrap();

    // Explicitly verify all post-OPTIMIZE morsels hit `ParquetMorsel` across full, subset, and
    // 0-col scans.
    assert_all_morsels_are_parquet_fast_path(&loc, None);
    assert_all_morsels_are_parquet_fast_path(&loc, Some(&[0, 3]));
    assert_all_morsels_are_parquet_fast_path(&loc, Some(&[]));

    // Verify Scan(Post-OPTIMIZE) ≡ Scan(Pre-OPTIMIZE) ≡ IcebergAdaptedMorsel.
    assert_eq!(query_rows(&mut ctx, "SELECT COUNT(*) FROM t"), pre_count);
    assert_eq!(
        query_rows(&mut ctx, "SELECT COUNT(*), SUM(amount) FROM t"),
        pre_full
    );
    assert_eq!(
        query_rows(&mut ctx, "SELECT id, amount FROM t ORDER BY id"),
        pre_subset
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT category, COUNT(*), SUM(amount) FROM t GROUP BY category ORDER BY category"
        ),
        pre_agg
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT id, amount FROM t WHERE id >= 500 AND category = 3 ORDER BY id"
        ),
        pre_filtered
    );
    let post_opt_all = query_rows(&mut ctx, "SELECT * FROM t ORDER BY id");
    let (post_opt_adapted, post_opt_row_ids) = read_via_adapted_oracle(&loc);
    assert_eq!(post_opt_all, pre_all);
    assert_eq!(post_opt_all, post_opt_adapted);
    assert_eq!(
        post_opt_row_ids, pre_row_ids,
        "OPTIMIZE must preserve exact Iceberg v3 _row_id lineage"
    );

    // 2. CoW DELETE (25% >= 20% threshold) rewrites files with trailing lineage columns.
    ctx.execute_etl_sql("DELETE FROM t WHERE id % 4 = 1")
        .unwrap();

    assert_all_morsels_are_parquet_fast_path(&loc, None);
    assert_all_morsels_are_parquet_fast_path(&loc, Some(&[0, 3]));
    assert_all_morsels_are_parquet_fast_path(&loc, Some(&[]));

    let post_cow_all = query_rows(&mut ctx, "SELECT * FROM t ORDER BY id");
    let (post_cow_adapted, post_cow_row_ids) = read_via_adapted_oracle(&loc);
    assert_eq!(post_cow_all, post_cow_adapted);
    assert_eq!(
        query_rows(&mut ctx, "SELECT COUNT(*) FROM t"),
        vec![vec![ScalarValue::Int64(post_cow_adapted.len() as i64)]]
    );
    for (id, rid) in &post_cow_row_ids {
        assert_eq!(
            pre_row_ids.get(id),
            Some(rid),
            "CoW DELETE must preserve _row_id for surviving row id={id}"
        );
    }

    // 3. True schema evolution (`ALTER TABLE ADD COLUMN`) must cleanly fall back to
    //    `IcebergAdaptedMorsel`.
    ctx.execute_etl_sql("ALTER TABLE t ADD COLUMN extra BIGINT")
        .unwrap();
    let evolved_src = IcebergTableSource::open_location(
        "t",
        &loc.to_string_lossy(),
        None,
        StorageCredentials::default(),
    )
    .unwrap();
    let (evolved_morsels, _) = evolved_src
        .plan_morsels(ScanPlanRequest::new(None, &[], 512))
        .unwrap();
    assert!(!evolved_morsels.is_empty());
    for m in &evolved_morsels {
        assert!(
            format!("{m:?}").contains("IcebergAdaptedMorsel"),
            "schema-evolved file missing new column must fall back to IcebergAdaptedMorsel, got {m:?}"
        );
    }
    let evolved_rows = query_rows(&mut ctx, "SELECT id, extra FROM t ORDER BY id LIMIT 5");
    assert_eq!(evolved_rows.len(), 5);
    for row in &evolved_rows {
        assert_eq!(row[1], ScalarValue::Null(goose_ir::DataType::Int64));
    }
}
