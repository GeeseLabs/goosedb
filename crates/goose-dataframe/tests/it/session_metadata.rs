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

use goose_dataframe::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::WorkspaceTestExt;
use crate::sql_fixture::SqlFixture;

#[test]
fn metadata_is_available_as_dataframes_and_script_results() {
    let mut ctx = SessionContext::new().with_read_only(true);
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    ctx.register_memory("records", schema, Vec::new());

    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql("SELECT 'first; value'; SHOW TABLES")
        .unwrap()
    else {
        panic!("expected final statement rows")
    };
    assert_eq!(
        batches[0].get_row(0)[0],
        ScalarValue::Utf8("records".into())
    );
    let tables = ctx.fixture_query("SHOW TABLES").unwrap().collect().unwrap();
    assert_eq!(tables[0].get_row(0)[0], ScalarValue::Utf8("records".into()));
    for sql in ["DESCRIBE records", "SHOW COLUMNS FROM records"] {
        let columns = ctx.fixture_query(sql).unwrap().collect().unwrap();
        assert_eq!(columns[0].get_row(0)[0], ScalarValue::Utf8("id".into()));
    }
}

#[test]
fn retired_lake_format_is_rejected() {
    let mut ctx = SessionContext::new();
    for sql in [
        "CREATE TABLE removed USING DELTA LOCATION 'unused' AS SELECT 1",
        "COPY (SELECT 1) TO 'unused' (FORMAT DELTA)",
    ] {
        assert!(ctx.execute_etl_sql(sql).is_err(), "{sql}");
    }
    assert!(
        ctx.fixture_query("SELECT * FROM delta_scan('unused')")
            .is_err()
    );
}

#[test]
fn a_single_sql_scan_outlives_its_first_aws_session() {
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::aws_credentials::rotation_fixture::RotatingStore;
    use goose_io::write_parquet_file;
    let tmp = std::env::temp_dir().join(format!("goose-rotation-{}.parquet", std::process::id()));
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let values: Vec<_> = (0..131_072_i64)
        .map(|n| ScalarValue::Int64((n * 65_537) % 131_072))
        .collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let row = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    write_parquet_file(&tmp, &schema, &[row], 8192).unwrap();
    let store = Arc::new(RotatingStore::new(std::fs::read(&tmp).unwrap()));
    std::fs::remove_file(tmp).unwrap();
    let keys = (0..8).map(|i| format!("part-{i}.parquet")).collect();
    let table = ParquetTableSource::open_keys_with_object_store(
        "input",
        keys,
        store.clone(),
        ObjectStoreScanOptions {
            mode: ObjectStoreScanMode::NaiveSerial,
            io_concurrency: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    ctx.register_table("input", Arc::new(table));
    let start = store.elapsed_ms();
    let issued = store.issued();
    let rows = ctx
        .fixture_query("SELECT MAX(n % 101) AS largest FROM input")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(rows[0].get_row(0)[0], ScalarValue::Int64(100));
    assert!(store.elapsed_ms() - start > 900_000);
    assert!(store.issued() >= issued + 2);
}

#[test]
fn test_object_store_sql_join_agg_and_limit_cancellation() {
    use goose_exec::ExecutionConfig;
    use goose_io::CoalesceOptions;
    use goose_io::ObjectStore;
    use goose_io::ObjectStoreScanMode;
    use goose_io::ObjectStoreScanOptions;
    use goose_io::ParquetTableSource;
    use goose_io::SimulatedObjectStore;
    use goose_io::SimulatedObjectStoreConfig;
    use goose_io::write_parquet_file;

    let dir = std::env::temp_dir().join(format!("goose_df_objstore_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let dim_schema = Schema::new(vec![
        Field::new("d_id", DataType::Int64, false),
        Field::new("d_region", DataType::Utf8, false),
    ]);
    let dim_batch = RowVector::new(
        Arc::new(dim_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(1..=10i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &(1..=10usize)
                    .map(|i| ScalarValue::Utf8(if i % 2 == 0 { "EAST" } else { "WEST" }.into()))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let dim_path = dir.join("dim.parquet");
    write_parquet_file(&dim_path, &dim_schema, &[dim_batch], 10).unwrap();

    let fact_schema = Schema::new(vec![
        Field::new("f_id", DataType::Int64, false),
        Field::new("f_dim_id", DataType::Int64, false),
        Field::new("f_amount", DataType::Int64, false),
    ]);
    let mut fact_batches = Vec::new();
    for rg in 0..8usize {
        let start = (rg * 200) as i64;
        let ids: Vec<ScalarValue> = (0..200).map(|i| ScalarValue::Int64(start + i)).collect();
        let dim_ids: Vec<ScalarValue> = (0..200)
            .map(|i| ScalarValue::Int64(((start + i) % 10) + 1))
            .collect();
        let amts: Vec<ScalarValue> = (0..200)
            .map(|i| ScalarValue::Int64(((start + i) % 100) + 1))
            .collect();
        fact_batches.push(
            RowVector::new(
                Arc::new(fact_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &dim_ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &amts).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let fact_path = dir.join("fact.parquet");
    write_parquet_file(&fact_path, &fact_schema, &fact_batches, 200).unwrap();

    let store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
            ttfb_ms: 10.0,
            ttfb_jitter_ms: 2.0,
            p99_tail_ms: 0.0,
            p99_prob: 0.0,
            per_stream_mb_s: 80.0,
            total_bandwidth_mb_s: 1250.0,
            max_concurrency: 32,
            enable_cache: false,
        }));
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(200);

    let mut ctx_local = SessionContext::with_config(cfg.clone());
    ctx_local
        .register_parquet("dim", vec![dim_path.clone()])
        .unwrap();
    ctx_local
        .register_parquet("fact", vec![fact_path.clone()])
        .unwrap();

    let opt_opts = ObjectStoreScanOptions {
        io_concurrency: 16,
        prefetch_morsels: 8,
        coalesce: CoalesceOptions::default(),
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    };
    let naive_opts = ObjectStoreScanOptions {
        mode: ObjectStoreScanMode::NaiveSerial,
        ..opt_opts.clone()
    };

    let dim_os = ParquetTableSource::open_with_object_store(
        "dim",
        vec![dim_path],
        Arc::clone(&store),
        opt_opts.clone(),
    )
    .unwrap();
    let fact_os = ParquetTableSource::open_with_object_store(
        "fact",
        vec![fact_path],
        Arc::clone(&store),
        opt_opts,
    )
    .unwrap();

    let mut ctx_naive = SessionContext::with_config(cfg.clone());
    ctx_naive.register_table(
        "dim",
        Arc::new(dim_os.with_object_store_options(naive_opts.clone())),
    );
    ctx_naive.register_table(
        "fact",
        Arc::new(fact_os.with_object_store_options(naive_opts)),
    );

    let mut ctx_opt = SessionContext::with_config(cfg);
    ctx_opt.register_table("dim", Arc::new(dim_os));
    ctx_opt.register_table("fact", Arc::new(fact_os));

    let sql = "SELECT d_region, SUM(f_amount) AS total_amt, COUNT(*) AS cnt \
                   FROM fact JOIN dim ON f_dim_id = d_id \
                   WHERE d_region = 'EAST' \
                   GROUP BY d_region ORDER BY d_region";

    let run_sql = |ctx: &SessionContext, q: &str| {
        let df = ctx.fixture_query(q).unwrap();
        let schema = Arc::new(df.optimized_plan().unwrap().schema());
        let combined = RowVector::concat(schema, &df.collect().unwrap()).unwrap();
        (0..combined.num_rows)
            .map(|r| combined.get_row(r))
            .collect::<Vec<_>>()
    };

    let r_local = run_sql(&ctx_local, sql);
    let r_naive = run_sql(&ctx_naive, sql);
    let r_opt = run_sql(&ctx_opt, sql);
    assert_eq!(r_local.len(), 1);
    assert_eq!(r_naive, r_local);
    assert_eq!(r_opt, r_local);

    // LIMIT query: verify exact row count and clean prefetcher teardown (inflight == 0)
    store.metrics().unwrap().reset();
    let lim_rows = run_sql(&ctx_opt, "SELECT f_id, f_amount FROM fact LIMIT 5");
    assert_eq!(lim_rows.len(), 5);
    let deadline = goose_vector::QueryDeadline::after_ms(Some(5000));
    while store.metrics().unwrap().snapshot().inflight_current != 0 {
        assert_ne!(deadline.remaining_ms(), Some(0), "prefetch did not stop");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_dataframe_sink_and_etl_sql_closed_loop() {
    let dir = std::env::temp_dir().join(format!("goose_df_etl_closed_loop_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let warehouse = dir.join("warehouse");
    std::fs::create_dir_all(&warehouse).unwrap();
    let mut ctx = SessionContext::new();
    ctx.edit_workspace(&format!(
        r#"[defaults]
catalog="main"
[catalogs.main]
type="directory"
uri="{}"
read_only=false"#,
        warehouse.to_string_lossy().replace('\\', "\\\\")
    ))
    .unwrap();

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("rev", DataType::Int64, false),
    ]);
    let n = 600usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let yrs: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Int32(if i % 3 == 0 {
                1993
            } else if i % 3 == 1 {
                1994
            } else {
                1995
            })
        })
        .collect();
    let regs: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(if i % 2 == 0 {
                "ASIA".into()
            } else {
                "EUROPE".into()
            })
        })
        .collect();
    let revs: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Int64((i as i64 + 1) * 10))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Int32, &yrs).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regs).unwrap(),
            Vector::from_scalars(&DataType::Int64, &revs).unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("sales", schema, vec![batch]);

    // Write a single Parquet file and an Iceberg v3 table.
    let df_pq_path = dir.join("df_out.parquet");
    let output = ctx.execute_etl_sql(&format!("COPY (SELECT * FROM sales WHERE yr = 1993) TO '{}' (FORMAT PARQUET, PROFILE 'compact_archive', MODE OVERWRITE)",df_pq_path.display())).unwrap();
    let pq_sum = output.sink_summary().unwrap();

    assert_eq!(pq_sum.rows_written, 200);
    assert_eq!(pq_sum.files_written, 1);
    assert!(df_pq_path.exists());

    let df_ice_dir = dir.join("df_iceberg");
    let output = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT * FROM sales WHERE yr = 1993) TO '{}' (FORMAT ICEBERG, MODE OVERWRITE)",
            df_ice_dir.display()
        ))
        .unwrap();
    let ice_sum = output.sink_summary().unwrap();

    assert_eq!(ice_sum.rows_written, 200);
    assert_eq!(ice_sum.format_version, Some(3));
    assert!(ice_sum.snapshot_id.is_some());

    // Append a second Iceberg snapshot.
    let output = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT * FROM sales WHERE yr = 1994) TO '{}' (FORMAT ICEBERG, MODE APPEND)",
            df_ice_dir.display()
        ))
        .unwrap();
    let ice_app = output.sink_summary().unwrap();

    assert_eq!(ice_app.rows_written, 200);
    assert_eq!(ice_app.format_version, Some(3));
    assert_ne!(ice_app.snapshot_id, ice_sum.snapshot_id);

    // Register & verify both current snapshot (400 rows) and time-travel snapshot 1 (200 rows)
    ctx.register_iceberg("ice_cur", &df_ice_dir, None).unwrap();
    ctx.register_iceberg("ice_snap1", &df_ice_dir, ice_sum.snapshot_id)
        .unwrap();
    let cur_cnt = ctx
        .fixture_query("SELECT COUNT(*) FROM ice_cur")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(cur_cnt[0].get_row(0)[0], ScalarValue::Int64(400));
    let s1_cnt = ctx
        .fixture_query("SELECT COUNT(*) FROM ice_snap1")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(s1_cnt[0].get_row(0)[0], ScalarValue::Int64(200));

    // 2. SessionContext::execute_sql(&self) with COPY (...) TO '<path>' (partitioned!)
    let copy_dir = dir.join("copy_partitioned");
    let copy_sql = format!(
        "COPY (SELECT id, yr, region, rev FROM sales WHERE yr IN (1993, 1994)) TO '{}' (FORMAT PARQUET, PROFILE 'fast_query', MODE 'overwrite', PARTITION_BY (yr))",
        copy_dir.display()
    );
    let copy_out = ctx.fixture_output(&copy_sql).unwrap();
    let copy_summary = copy_out
        .sink_summary()
        .expect("COPY should return SinkCommitSummary");
    assert_eq!(copy_summary.rows_written, 400);
    assert!(copy_dir.join("yr=1993").exists());
    assert!(copy_dir.join("yr=1994").exists());

    // 3. SessionContext::execute_etl_sql(&mut self): Iceberg v3 CTAS -> query -> INSERT INTO ->
    //    query!
    let ctas_ice_dir = dir.join("ctas_ice");
    let ctas_sql = format!(
        "CREATE TABLE etl_ice LOCATION '{}' OPTIONS (FORMAT = 'iceberg', PROFILE = 'balanced') AS SELECT id, yr, region, rev FROM sales WHERE yr = 1993",
        ctas_ice_dir.display()
    );
    let ctas_out = ctx.execute_etl_sql(&ctas_sql).unwrap();
    let ctas_sum = ctas_out.sink_summary().unwrap();
    assert_eq!(ctas_sum.rows_written, 200);
    assert_eq!(ctas_sum.format_version, Some(3));

    // Immediate query without manual registration!
    let r1 = ctx
        .fixture_query("SELECT COUNT(*), SUM(rev) FROM etl_ice")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(r1[0].get_row(0)[0], ScalarValue::Int64(200));

    // INSERT INTO etl_ice appends 1994 rows and auto-refreshes the table!
    let ins_out = ctx
        .execute_etl_sql(
            "INSERT INTO etl_ice SELECT id, yr, region, rev FROM sales WHERE yr = 1994",
        )
        .unwrap();
    assert_eq!(ins_out.sink_summary().unwrap().rows_written, 200);
    let r2 = ctx
        .fixture_query("SELECT COUNT(*) FROM etl_ice")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(r2[0].get_row(0)[0], ScalarValue::Int64(400));

    // INSERT OVERWRITE etl_ice replaces with only 1995 rows!
    let ov_out = ctx
        .execute_etl_sql(
            "INSERT OVERWRITE etl_ice SELECT id, yr, region, rev FROM sales WHERE yr = 1995",
        )
        .unwrap();
    assert_eq!(ov_out.sink_summary().unwrap().rows_written, 200);
    let r3 = ctx
        .fixture_query("SELECT COUNT(*), MIN(yr), MAX(yr) FROM etl_ice")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(r3[0].get_row(0)[0], ScalarValue::Int64(200));
    assert_eq!(r3[0].get_row(0)[1], ScalarValue::Int32(1995));
    assert_eq!(r3[0].get_row(0)[2], ScalarValue::Int32(1995));

    // 4. Location-less CTAS in the active directory mount.
    let wh_out = ctx
        .execute_etl_sql(
            "CREATE OR REPLACE TABLE sales_wh AS SELECT id, rev FROM sales WHERE yr = 1993",
        )
        .unwrap();
    assert_eq!(wh_out.sink_summary().unwrap().rows_written, 200);
    let wh_cnt = ctx
        .fixture_query("SELECT COUNT(*) FROM sales_wh")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(wh_cnt[0].get_row(0)[0], ScalarValue::Int64(200));

    // 5. EXPLAIN ANALYZE COPY works cleanly
    let exp_copy = format!(
        "EXPLAIN ANALYZE COPY (SELECT id FROM sales WHERE yr = 1995) TO '{}'",
        dir.join("explain_copy.parquet").display()
    );
    let SqlOutput::Explain(exp_txt) = ctx.fixture_output(&exp_copy).unwrap() else {
        panic!("Expected Explain");
    };
    assert!(
        exp_txt.contains("Sink Commit Summary [format=Parquet"),
        "{exp_txt}"
    );
    assert!(exp_txt.contains("rows=200, files=1"), "{exp_txt}");
    assert!(exp_txt.contains("explain_copy.parquet"), "{exp_txt}");
    assert!(dir.join("explain_copy.parquet").is_file());
    assert!(exp_txt.contains("Output rows: 1"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cloned_self_join_remaps_qualified_prebound_right_filter() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(30),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("t", schema, vec![batch]);

    let joined = ctx
        .fixture_query("SELECT * FROM t AS l JOIN t AS r ON l.k = r.k AND r.v > l.v")
        .unwrap();
    let batches = joined.collect().unwrap();
    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
    // Pairs (l.v, r.v) from {10, 20, 30} with r.v > l.v are (10,20), (10,30), (20,30) = 3 rows.
    // Without right-qualifier ColumnId remapping, r.v > l.v evaluates as l.v > l.v = 0 rows.
    assert_eq!(total_rows, 3);
}
