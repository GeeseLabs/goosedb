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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::ParquetTableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableWriter;
use goose_session::SessionContext;
use goose_test_utils::fixtures::collect_formatted;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::sql_fixture::SqlFixture;

fn hive(root: &std::path::Path, text: bool) -> Arc<ParquetTableSource> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    let mut partitions = vec![
        ("2026-01-01", "us", 1, 150),
        ("2026-01-01", "eu", 2, 50),
        ("2026-01-02", "eu", 3, 200),
        ("__HIVE_DEFAULT_PARTITION__", "us", 4, 300),
    ];
    if text {
        // Keep ds textual for comparisons to strings outside the date domain.
        partitions.push(("other", "eu", 5, 400));
    }
    for (ds, region, id, amount) in partitions {
        let dir = root.join(format!("ds={ds}/region={region}"));
        std::fs::create_dir_all(&dir).unwrap();
        let batch = row_batch(
            &schema,
            &[
                vec![ScalarValue::Int64(id)],
                vec![ScalarValue::Int64(amount)],
            ],
        );
        write_parquet_file(&dir.join("part.parquet"), &schema, &[batch], 8).unwrap();
    }
    Arc::new(
        ParquetTableSource::open_locations(
            "hive_tbl",
            vec![root.display().to_string()],
            Default::default(),
        )
        .unwrap(),
    )
}

#[test]
fn hive_exact_filters_drop_both_hidden_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let source = hive(dir.path(), false);
    for config in [
        ExecutionConfig::default().with_num_drivers(1),
        ExecutionConfig::default().with_num_drivers(4),
        ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
    ] {
        let mut ctx = SessionContext::with_config(config);
        ctx.register_table("hive_tbl".to_owned(), source.clone());
        for (sql, projection, expected) in [
            (
                "SELECT COUNT(*) FROM hive_tbl WHERE ds = '2026-01-01' AND amount > 100",
                "[]",
                vec!["1"],
            ),
            (
                "SELECT id FROM hive_tbl WHERE ds = '2026-01-01'",
                "[id]",
                vec!["1", "2"],
            ),
            (
                "SELECT id FROM hive_tbl WHERE ds IS NULL",
                "[id]",
                vec!["4"],
            ),
            (
                "SELECT id FROM hive_tbl WHERE region LIKE 'u_'",
                "[id]",
                vec!["1", "4"],
            ),
            (
                "SELECT id FROM hive_tbl WHERE region NOT IN ('eu', NULL)",
                "[id]",
                vec![],
            ),
        ] {
            let plan = ctx.fixture_query(sql).unwrap().explain().unwrap();
            assert!(!plan.contains("FilterExec"), "{sql}\n{plan}");
            assert!(
                plan.contains(&format!("MorselScanExec: hive_tbl projection={projection}"))
                    || (expected.is_empty() && !plan.contains("MorselScanExec")),
                "{sql}\n{plan}"
            );
            let mut rows = collect_formatted(&ctx, sql);
            rows.sort();
            assert_eq!(
                rows,
                expected.into_iter().map(|v| vec![v]).collect::<Vec<_>>(),
                "{sql}\n{plan}"
            );
        }
    }
}

#[test]
fn null_partition_is_unknown_for_equality_and_inequality() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_table("hive_tbl".to_owned(), hive(dir.path(), true));
    for (predicate, ids) in [
        ("ds IS NULL", vec!["4"]),
        ("ds = 'x'", vec![]),
        ("ds != 'x'", vec!["1", "2", "3", "5"]),
        ("ds IS DISTINCT FROM 'other'", vec!["1", "2", "3", "4"]),
        ("ds IN ('2026-01-02', NULL)", vec!["3"]),
        (
            "ds BETWEEN '2026-01-01' AND '2026-01-02'",
            vec!["1", "2", "3"],
        ),
    ] {
        let sql = format!("SELECT id FROM hive_tbl WHERE {predicate} ORDER BY id");
        assert_eq!(
            collect_formatted(&ctx, &sql),
            ids.into_iter().map(|v| vec![v]).collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

#[test]
fn scan_filters_match_materialized_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("f", DataType::Float64, true),
    ]);
    let batch = row_batch(
        &schema,
        &[
            (0..7).map(ScalarValue::Int64).collect(),
            (0..6)
                .map(ScalarValue::Int64)
                .chain([ScalarValue::Null(DataType::Int64)])
                .collect(),
            ["Éclair", "éCOLE", "_abc%", "Abc", "abcd", ""]
                .into_iter()
                .map(|s| ScalarValue::Utf8(s.to_owned()))
                .chain([ScalarValue::Null(DataType::Utf8)])
                .collect(),
            [-0.0, 0.0, f64::NAN, 2.0, 7.0, -9.0]
                .into_iter()
                .map(ScalarValue::Float64)
                .chain([ScalarValue::Null(DataType::Float64)])
                .collect(),
        ],
    );
    let path = dir.path().join("events.parquet");
    write_parquet_file(&path, &schema, std::slice::from_ref(&batch), 3).unwrap();
    let ice = dir.path().join("ice");
    IcebergTableWriter::write_table(&ice, &schema, std::slice::from_ref(&batch), None, 3, &[])
        .unwrap();
    ctx.register_parquet("pq", vec![path]).unwrap();
    ctx.register_iceberg("ice", &ice, None).unwrap();
    ctx.register_memory("mem", schema, vec![batch]);
    for predicate in [
        "k NOT BETWEEN 2 AND 4",
        "k IS DISTINCT FROM 1",
        "s ILIKE 'É%'",
        "contains(s, '%')",
    ] {
        let sql = format!("SELECT COUNT(*) FROM pq WHERE {predicate}");
        let plan = ctx.fixture_query(&sql).unwrap().explain().unwrap();
        assert!(
            !plan.contains("FilterExec") && plan.contains("MorselScanExec: pq projection=[]"),
            "{sql}\n{plan}"
        );
        assert_eq!(
            collect_formatted(&ctx, &sql),
            collect_formatted(&ctx, &format!("SELECT COUNT(*) FROM mem WHERE {predicate}")),
            "{sql}"
        );
    }
    for predicate in [
        "NOT (k = 3)",
        "NOT (k != 3)",
        "NOT (k <= 1)",
        "NOT (k IS NULL)",
        "NOT (k IS NOT NULL)",
        "k NOT IN (1,2)",
        "k IN (1,2,NULL)",
        "NOT (k IN (1,2,NULL))",
        "k NOT BETWEEN 2 AND 4",
        "NOT (k BETWEEN 0 AND 3)",
        "k IS DISTINCT FROM 1",
        "k IS NOT DISTINCT FROM 1",
        "k IS DISTINCT FROM NULL",
        "k IS NOT DISTINCT FROM NULL",
        "starts_with(s, 'ab')",
        "contains(s,'bc')",
        "ends_with(s,'c')",
        "contains(s,'%')",
        "starts_with(s,'_')",
        "s ILIKE 'É%'",
        "s NOT ILIKE '%ABC%'",
        "s ILIKE 'a%' AND k NOT BETWEEN 1 AND 3",
        "f IS NOT DISTINCT FROM CAST(0 AS DOUBLE)",
        "f IS DISTINCT FROM CAST(0 AS DOUBLE)",
        "NOT (f > CAST(5 AS DOUBLE))",
        "f NOT BETWEEN CAST(1 AS DOUBLE) AND CAST(5 AS DOUBLE)",
        "f NOT IN (CAST(0 AS DOUBLE),CAST(2 AS DOUBLE))",
        "TRY_CAST(k AS DOUBLE) > 3",
    ] {
        let query = |name| format!("SELECT id FROM {name} WHERE {predicate} ORDER BY id");
        let expected = collect_formatted(&ctx, &query("mem"));
        for name in ["pq", "ice"] {
            let sql = query(name);
            assert_eq!(collect_formatted(&ctx, &sql), expected, "{sql}");
        }
    }
}
