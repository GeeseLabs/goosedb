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

//! End-to-end SQL differential parity, `EXPLAIN` (`ValuesExec` vs `MorselScanExec`), and
//! zero-scan-I/O verification for [`goose_optimizer::rules::MinMaxLengthFold`] (A4 + A5) over
//! real `.goose` multi-stripe, multi-file, empty, all-NULL, mixed-legacy, and delete-marked
//! tables.

use std::any::Any;
use std::path::Path;
use std::sync::Arc;

use goose_ir::ColumnLengthStats;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::goose_db::GooseFile;
use goose_lakehouse::goose_db::GooseFileWriter;
use goose_lakehouse::goose_db::GooseTableSource;
use goose_lakehouse::goose_db::GooseWriteOptions;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::source::TableStorage;

fn eval_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let batches = match ctx.execute_etl_sql(sql).expect("query execution") {
        SqlOutput::Rows { batches, .. } => batches,
        SqlOutput::Explain(text) => panic!("unexpected EXPLAIN output for `{sql}`:\n{text}"),
    };
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows {
            if batch.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                continue;
            }
            let mut row = Vec::with_capacity(batch.columns.len());
            for c in &batch.columns {
                row.push(c.get_scalar(r));
            }
            rows.push(row);
        }
    }
    rows
}

fn explain_text(ctx: &mut SessionContext, sql: &str) -> String {
    match ctx
        .execute_etl_sql(&format!("EXPLAIN {sql}"))
        .expect("explain")
    {
        SqlOutput::Explain(text) => text,
        SqlOutput::Rows { .. } => panic!("expected Explain output for `{sql}`"),
    }
}

type TestRow<'a> = (i64, Option<&'a str>, Option<&'a [u8]>, Option<&'a str>);

fn make_batch(schema: &Arc<Schema>, rows: &[TestRow<'_>]) -> RowVector {
    let ids = Vector::from_scalars(
        &DataType::Int64,
        &rows
            .iter()
            .map(|(id, ..)| ScalarValue::Int64(*id))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let s = Vector::from_scalars(
        &DataType::Utf8,
        &rows
            .iter()
            .map(|(_, s, ..)| match s {
                Some(v) => ScalarValue::Utf8((*v).to_owned()),
                None => ScalarValue::Null(DataType::Utf8),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let b = Vector::from_scalars(
        &DataType::Binary,
        &rows
            .iter()
            .map(|(_, _, b, _)| match b {
                Some(v) => ScalarValue::Binary((*v).to_vec()),
                None => ScalarValue::Null(DataType::Binary),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let all_null = Vector::from_scalars(
        &DataType::Utf8,
        &rows
            .iter()
            .map(|(_, _, _, a)| match a {
                Some(v) => ScalarValue::Utf8((*v).to_owned()),
                None => ScalarValue::Null(DataType::Utf8),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    RowVector::new(Arc::clone(schema), vec![ids, s, b, all_null]).unwrap()
}

fn write_goose_stripes(path: &Path, schema: &Schema, batches: &[RowVector]) {
    let opts = GooseWriteOptions {
        page_rows: Some(32),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(path, schema, opts).unwrap();
    for batch in batches {
        writer.write_batch(batch).unwrap();
        writer.flush_stripe().unwrap();
    }
    writer.finish().unwrap();
}

/// Thin wrapper over [`GooseTableSource`] that simulates either a legacy partition (missing length
/// stats on partition 0) or a row-level delete vector on partition 0, verifying A5's `NoInfo`
/// bailout and pruned-legacy fold end-to-end.
struct PartitionOverrideSource {
    name: String,
    inner: Arc<GooseTableSource>,
    strip_p0_length_stats: bool,
    mark_p0_deleted: bool,
}

impl TableSource for PartitionOverrideSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn storage(&self) -> TableStorage<'_> {
        self.inner.storage()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn column_length_stats(&self, _name: &str) -> Option<ColumnLengthStats> {
        // Incomplete or delete-bearing table cannot advertise global exact stats.
        None
    }

    fn length_partitions(
        &self,
        length_columns: &[&str],
        filter_columns: &[&str],
    ) -> Option<Vec<PartitionLengthSummary>> {
        let mut parts = self
            .inner
            .length_partitions(length_columns, filter_columns)?;
        if let Some(p0) = parts.first_mut() {
            if self.strip_p0_length_stats {
                p0.length_stats.fill(None);
            }
            if self.mark_p0_deleted {
                p0.has_deletes = true;
            }
        }
        Some(parts)
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn plan_local_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(ScanMorsels, ScanPlanStats), IoError> {
        self.inner.plan_local_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, batch_size)
    }
}

#[test]
fn end_to_end_min_max_length_fold_a4_and_a5_parity_and_zero_io() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Binary, true),
        Field::new("all_null", DataType::Utf8, true),
    ]));

    // Stripe 0 (id 0..63): empty string, ASCII, multibyte UTF-8 ("é" 2B/1C, "中文😀" 10B/3C),
    // NULLs.
    let mut s0_rows: Vec<TestRow<'_>> = Vec::new();
    for i in 0..64i64 {
        let s = match i % 5 {
            0 => None,
            1 => Some(""),
            2 => Some("é"),
            3 => Some("ab"),
            _ => Some("中文😀"),
        };
        let b: Option<&[u8]> = match i % 4 {
            0 => None,
            1 => Some(b""),
            2 => Some(b"xy"),
            _ => Some(b"12345"),
        };
        s0_rows.push((i, s, b, None));
    }

    // Stripe 1 (id 100..163): strictly longer strings (12..20 chars, 12..40 bytes), non-null.
    let s1_short = "abcdefghijkl"; // 12B / 12C
    let s1_long = "éééééééééééééééééééé"; // 40B / 20C
    let s1_rows: Vec<TestRow<'_>> = (100..164i64)
        .map(|i| {
            let s = if i % 2 == 0 { s1_short } else { s1_long };
            let b: &[u8] = if i % 2 == 0 {
                b"0123456789"
            } else {
                b"012345678901234567890123456789"
            };
            (i, Some(s), Some(b), None)
        })
        .collect();

    // Stripe 2 (id 200..231): all-NULL s & b (Neutral partition).
    let s2_rows: Vec<TestRow<'_>> = (200..232i64).map(|i| (i, None, None, None)).collect();

    let b0 = make_batch(&schema, &s0_rows);
    let b1 = make_batch(&schema, &s1_rows);
    let b2 = make_batch(&schema, &s2_rows);

    let file1 = dir.path().join("part1.goose");
    let file2 = dir.path().join("part2.goose");
    let empty_file = dir.path().join("empty.goose");
    write_goose_stripes(&file1, &schema, std::slice::from_ref(&b0));
    write_goose_stripes(&file2, &schema, &[b1.clone(), b2.clone()]);
    write_goose_stripes(&empty_file, &schema, &[]);

    let combined = RowVector::concat(Arc::clone(&schema), &[b0, b1, b2]).unwrap();
    let mem_src = Arc::new(MemoryTableSource::new(
        "t_mem",
        (*schema).clone(),
        vec![combined],
    ));
    let empty_mem = Arc::new(MemoryTableSource::new("e_mem", (*schema).clone(), vec![]));

    let open_multi = |name: &str| {
        Arc::new(
            GooseTableSource::open_locations(
                name,
                vec![
                    file1.to_string_lossy().to_string(),
                    file2.to_string_lossy().to_string(),
                ],
                goose_io::credentials::StorageCredentials::default(),
            )
            .unwrap(),
        )
    };
    let goose_src = open_multi("t_goose");
    let legacy_inner = open_multi("t_legacy");
    let delete_inner = open_multi("t_deleted");
    let empty_goose = Arc::new(
        GooseFile::open_location(
            &empty_file.to_string_lossy(),
            goose_io::credentials::StorageCredentials::default(),
        )
        .unwrap()
        .open_table("e_goose"),
    );

    let mut ctx = SessionContext::new();
    ctx.register_table("t_mem", mem_src as Arc<dyn TableSource>);
    ctx.register_table("t_goose", Arc::clone(&goose_src) as Arc<dyn TableSource>);
    ctx.register_table(
        "t_legacy",
        Arc::new(PartitionOverrideSource {
            name: "t_legacy".to_owned(),
            inner: Arc::clone(&legacy_inner),
            strip_p0_length_stats: true,
            mark_p0_deleted: false,
        }) as Arc<dyn TableSource>,
    );
    ctx.register_table(
        "t_deleted",
        Arc::new(PartitionOverrideSource {
            name: "t_deleted".to_owned(),
            inner: Arc::clone(&delete_inner),
            strip_p0_length_stats: false,
            mark_p0_deleted: true,
        }) as Arc<dyn TableSource>,
    );
    ctx.register_table("e_mem", empty_mem as Arc<dyn TableSource>);
    ctx.register_table("e_goose", Arc::clone(&empty_goose) as Arc<dyn TableSource>);

    // 1. Queries that MUST fold to ValuesExec with 0 scan bytes (A4 + A5):
    let folded_queries = [
        // A4 unfiltered UTF-8 char/byte + Binary + COUNT(*)/COUNT(s)
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)), MIN(OCTET_LENGTH(s)), MAX(OCTET_LENGTH(s)), \
                MIN(LENGTH(b)), MAX(LENGTH(b)), MIN(OCTET_LENGTH(b)), MAX(OCTET_LENGTH(b)), \
                COUNT(*), COUNT(s) FROM {t}",
        // A4 all-NULL column -> NULL::Int32
        "SELECT MIN(LENGTH(all_null)), MAX(OCTET_LENGTH(all_null)), COUNT(*) FROM {t}",
        // A5 filter removing global extremum (prunes Stripe 0, keeps Stripe 1 Exact + Stripe 2
        // Neutral)
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)), MIN(OCTET_LENGTH(s)), MAX(OCTET_LENGTH(s)) \
         FROM {t} WHERE id >= 100",
        // A5 partial Bound on Stripe 0 (id >= 32: len [0..10]), ExactValue on Stripe 1 (max
        // 20C/40B)
        "SELECT MAX(LENGTH(s)), MAX(OCTET_LENGTH(s)) FROM {t} WHERE id >= 32",
        // A5 empty-result filter -> folds to NULL::Int32
        "SELECT MIN(LENGTH(s)), MAX(OCTET_LENGTH(s)) FROM {t} WHERE id > 999999",
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {t} WHERE LENGTH(s) > 500",
        // A5 length tautology on non-null rows
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {t} WHERE LENGTH(s) >= 0",
        // A5 empty-string predicate over Stripe 1 (min_byte_len = 12 >= 1 -> Tautology)
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {t} WHERE id >= 100 AND s <> ''",
    ];

    for tmpl in folded_queries {
        let g_sql = tmpl.replace("{t}", "t_goose");
        let m_sql = tmpl.replace("{t}", "t_mem");
        let explain = explain_text(&mut ctx, &g_sql);
        assert!(
            explain.contains("ValuesExec") && !explain.contains("MorselScanExec"),
            "expected metadata-only ValuesExec fold for `{g_sql}`, got:\n{explain}"
        );
        let before_bytes = goose_src.scan_metrics().bytes_read;
        let g_rows = eval_rows(&mut ctx, &g_sql);
        let after_bytes = goose_src.scan_metrics().bytes_read;
        assert_eq!(
            after_bytes - before_bytes,
            0,
            "expected 0 scan I/O bytes for folded `{g_sql}`"
        );
        assert_eq!(g_rows, eval_rows(&mut ctx, &m_sql), "parity for `{g_sql}`");
    }

    // 2. Zero-row `.goose` file folds to NULL::Int32 with 0 bytes read.
    let empty_sql = "SELECT MIN(LENGTH(s)), MAX(OCTET_LENGTH(s)), COUNT(*) FROM e_goose";
    let empty_explain = explain_text(&mut ctx, empty_sql);
    assert!(
        empty_explain.contains("ValuesExec") && !empty_explain.contains("MorselScanExec"),
        "expected ValuesExec on zero-row table:\n{empty_explain}"
    );
    assert_eq!(
        eval_rows(&mut ctx, empty_sql),
        eval_rows(
            &mut ctx,
            "SELECT MIN(LENGTH(s)), MAX(OCTET_LENGTH(s)), COUNT(*) FROM e_mem"
        )
    );
    assert_eq!(empty_goose.scan_metrics().bytes_read, 0);

    // 3. Mixed legacy / delete-marked partition 0:
    //    - Unfiltered hits partition 0 as NoInfo -> MUST fall back to MorselScanExec with exact
    //      parity.
    //    - `WHERE id >= 100` prunes partition 0 as Neutral -> FOLDS with 0 scan bytes!
    for (tbl, inner) in [("t_legacy", &legacy_inner), ("t_deleted", &delete_inner)] {
        let unfilt_sql = format!("SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {tbl}");
        let unfilt_explain = explain_text(&mut ctx, &unfilt_sql);
        assert!(
            unfilt_explain.contains("MorselScanExec"),
            "expected fallback on {tbl} unfiltered:\n{unfilt_explain}"
        );
        assert_eq!(
            eval_rows(&mut ctx, &unfilt_sql),
            eval_rows(&mut ctx, "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM t_mem")
        );

        let pruned_sql =
            format!("SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {tbl} WHERE id >= 100");
        let pruned_explain = explain_text(&mut ctx, &pruned_sql);
        assert!(
            pruned_explain.contains("ValuesExec") && !pruned_explain.contains("MorselScanExec"),
            "expected pruned-NoInfo ValuesExec fold on {tbl}:\n{pruned_explain}"
        );
        let before = inner.scan_metrics().bytes_read;
        let rows = eval_rows(&mut ctx, &pruned_sql);
        assert_eq!(inner.scan_metrics().bytes_read - before, 0);
        assert_eq!(
            rows,
            eval_rows(
                &mut ctx,
                "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM t_mem WHERE id >= 100"
            )
        );
    }

    // 4. Negative / fallback cases that MUST NOT fold (normal scan with exact parity):
    let non_folded_queries = [
        "SELECT MIN(LENGTH(s)) FROM {t} WHERE id >= 32",
        "SELECT MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {t} WHERE id = 5",
        "SELECT MIN(LENGTH(s)) FROM {t} WHERE s <> ''",
        "SELECT id % 2, MIN(LENGTH(s)), MAX(LENGTH(s)) FROM {t} GROUP BY id % 2 ORDER BY id % 2",
        "SELECT MIN(LENGTH(s)), AVG(LENGTH(s)) FROM {t}",
        "SELECT MIN(LENGTH(s)) FILTER (WHERE id >= 100) FROM {t}",
    ];
    for tmpl in non_folded_queries {
        let g_sql = tmpl.replace("{t}", "t_goose");
        let m_sql = tmpl.replace("{t}", "t_mem");
        let explain = explain_text(&mut ctx, &g_sql);
        assert!(
            explain.contains("MorselScanExec"),
            "expected normal scan fallback (MorselScanExec) for `{g_sql}`, got:\n{explain}"
        );
        assert_eq!(
            eval_rows(&mut ctx, &g_sql),
            eval_rows(&mut ctx, &m_sql),
            "fallback parity mismatch for `{g_sql}`"
        );
    }
}
