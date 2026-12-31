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

use std::path::PathBuf;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_session::SessionContext;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::register_tpch_memory;
use goose_test_utils::run_slt_str;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_test_utils::test_utils::error_matches;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn error_expectations_require_a_specific_non_internal_failure() {
    for pattern in ["", "Internal", "broken invariant"] {
        assert!(!error_matches(
            pattern,
            ErrorCode::Internal,
            "broken invariant"
        ));
    }
    let mut ctx = SessionContext::new();
    for directive in ["query", "statement"] {
        for pattern in ["", " Overflow"] {
            let input = format!("{directive} error{pattern}\nSELECT 1 / 0");
            assert!(run_slt_str(&mut ctx, &input, "case").is_err());
        }
    }
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

pub fn run_suite(ctx: &mut SessionContext, root: &std::path::Path, name: &str) {
    let workspace = workspace_root();
    let file = workspace.join("tests/sqllogictest").join(name);
    let fixtures = workspace.join("crates/goose-dataframe/tests/fixtures");
    let sql_path = |path: &std::path::Path| path.to_string_lossy().replace('\'', "''");
    let content = std::fs::read_to_string(file)
        .unwrap()
        .replace("{root}", &sql_path(root))
        .replace("{fixtures}", &sql_path(&fixtures));
    run_slt_str(ctx, &content, name).unwrap();
}

/// Declares one `#[test]` per standard suite, so suites run concurrently and fail by name.
/// `$run` takes the file name and must build its own session, workers and directories.
macro_rules! slt_tests {
    ($run:path) => {
        $crate::sql_logic::slt_tests! {
            $run:
            aggregates,
            analytical_queries,
            basic,
            column_write_options,
            correlated_three_valued_logic,
            ddl_and_try,
            decimal_overflow_masks,
            describe_views_and_ctes,
            distinct_and_try,
            exploratory,
            expressions_and_decimals,
            function_overloads,
            grouped_distinct_replay,
            grouping,
            hash_aggregate_oracle,
            iceberg_parquet,
            joins,
            joins_and_null_semantics,
            marks_and_completed_groups,
            nested_cte_bindings,
            numeric_ordering_regressions,
            product_api_pr3,
            product_api_r2,
            quantile_columns_json,
            quoted_and_builtin_functions,
            quoted_identifiers,
            recursive_grouping_nulls,
            scalar_functions_batch1,
            scope_and_contracts,
            subqueries_and_set_ops,
            variant,
            variant_flatten_batch3,
            variant_lateral_nulls,
            window_and_agg_batch2,
            window_timezone_boundaries,
            windows,
        }
    };
    ($run:path: $($suite:ident,)+) => {
        $(
            #[test]
            fn $suite() {
                $run(concat!(stringify!($suite), ".slt"));
            }
        )+

        #[test]
        fn every_suite_file_has_a_test() {
            $crate::sql_logic::assert_suites_match_files(&[
                $(concat!(stringify!($suite), ".slt")),+
            ]);
        }
    };
}
pub(crate) use slt_tests;

/// Fails when a top-level `.slt` file has no test in [`slt_tests`].
pub fn assert_suites_match_files(suites: &[&str]) {
    let mut files = std::fs::read_dir(workspace_root().join("tests/sqllogictest"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        // Plan expectations in rbo.slt are specific to the single-driver optimizer test.
        .filter(|name| name.ends_with(".slt") && name != "rbo.slt")
        .collect::<Vec<_>>();
    files.sort();
    assert_eq!(suites, files, "list every .slt file in slt_tests!");
}

/// Runs one standard suite in its own session and scratch directory.
pub fn run_standard_suite(
    config: ExecutionConfig,
    spill_dir: Option<&std::path::Path>,
    name: &str,
) {
    let dir = TestDir::new("slt_io");
    let mut ctx = SessionContext::with_config(config);
    if let Some(root) = spill_dir {
        ctx = ctx.with_spill_dir(root.to_path_buf());
    }
    match name {
        "grouped_distinct_replay.slt" => register_build_table(&mut ctx),
        "iceberg_parquet.slt" => register_storage_tables(
            &mut ctx,
            dir.path(),
            &workspace_root().join("tests/sqllogictest"),
        ),
        _ => register_tpch_memory(&mut ctx, 1000),
    }
    run_suite(&mut ctx, dir.path(), name);
}

fn register_build_table(ctx: &mut SessionContext) {
    let seed = SessionContext::new();
    let build = seed
        .fixture_query(
            "SELECT CAST(1 AS BIGINT) AS build_k,i%4096 AS build_v FROM range(8192) t(i)",
        )
        .unwrap();
    ctx.register_memory("build", build.schema(), build.collect().unwrap());
}

fn register_storage_tables(
    io_ctx: &mut SessionContext,
    dir: &std::path::Path,
    slt_dir: &std::path::Path,
) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("val", DataType::Float64, false),
        Field::new("dt", DataType::Date32, false),
    ]);
    let d93 = parse_date32("1993-06-01").unwrap();
    let d94 = parse_date32("1994-06-01").unwrap();
    let d95 = parse_date32("1995-06-01").unwrap();

    let batch = row_batch(
        &schema,
        &[
            [1, 2, 3, 4, 5, 6].map(ScalarValue::Int64).to_vec(),
            ["A", "B", "A", "B", "A", "B"]
                .map(|s| ScalarValue::Utf8(s.into()))
                .to_vec(),
            [5.0, 15.0, 10.0, 20.0, 30.0, 40.0]
                .map(ScalarValue::Float64)
                .to_vec(),
            [d93, d93, d94, d94, d95, d95]
                .map(ScalarValue::Date32)
                .to_vec(),
        ],
    );

    let pq_path = dir.join("events.parquet");
    write_parquet_file(&pq_path, &schema, std::slice::from_ref(&batch), 2).unwrap();

    let ice_dir = dir.join("ice_events");
    IcebergTableWriter::write_table(
        &ice_dir,
        &schema,
        std::slice::from_ref(&batch),
        Some(PartitionConfig {
            source_col: "dt".into(),
            partition_field_name: "dt_year".into(),
            transform: PartitionTransform::Year,
        }),
        65_536,
        &[],
    )
    .unwrap();

    let ice_del_dir = dir.join("ice_events_deleted");
    IcebergTableWriter::write_table(
        &ice_del_dir,
        &schema,
        &[batch],
        Some(PartitionConfig {
            source_col: "dt".into(),
            partition_field_name: "dt_year".into(),
            transform: PartitionTransform::Year,
        }),
        65_536,
        &[(1, vec![0])], // file 1 is year 1994, delete row 0 (val=10.0)
    )
    .unwrap();

    io_ctx.register_parquet("pq_events", vec![pq_path]).unwrap();
    io_ctx
        .register_iceberg("ice_events", &ice_dir, None)
        .unwrap();
    io_ctx
        .register_iceberg("ice_events_deleted", &ice_del_dir, None)
        .unwrap();

    register_evolved_tables(io_ctx, dir, &slt_dir.join("fixtures/iceberg"));
}

// Keep manifest paths local to this run. The two tiny physical fixtures preserve field IDs
// and byte layouts an ordinary write using the current logical schema would discard.
fn register_evolved_tables(
    ctx: &mut SessionContext,
    root: &std::path::Path,
    fixtures: &std::path::Path,
) {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Int32,
        false,
    )]));
    let values = Vector::from_scalars(
        &DataType::Int32,
        &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
    )
    .unwrap();
    let batch = RowVector::new(schema.clone(), vec![values]).unwrap();
    let read_schemas: serde_json::Value =
        serde_json::from_slice(&std::fs::read(fixtures.join("read-schemas.json")).unwrap())
            .unwrap();
    for (name, physical_file) in [
        ("evolved", "nested.parquet"),
        ("added", "nested.parquet"),
        ("native", "variant.parquet"),
    ] {
        let table_dir = root.join(name);
        IcebergTableWriter::write_table(
            &table_dir,
            &schema,
            std::slice::from_ref(&batch),
            None,
            1024,
            &[(0, vec![0])],
        )
        .unwrap();
        std::fs::copy(
            fixtures.join(physical_file),
            table_dir.join("data/part-00000.parquet"),
        )
        .unwrap();
        let path = table_dir.join("metadata/v1.metadata.json");
        let mut meta: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        meta["schemas"][0]["fields"][0]["type"] = read_schemas[name].clone();
        meta["schemas"][0]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "id":13, "name":"json_text", "required":false, "type":"variant"
            }));
        std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
        ctx.register_iceberg(name, &table_dir, None).unwrap();
    }
}
