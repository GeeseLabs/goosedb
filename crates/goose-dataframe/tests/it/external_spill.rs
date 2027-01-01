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

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::DiskSpillRuntime;
use goose_io::StreamingParquetWriter;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json;
use goose_lakehouse::GooseTableSource;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::write_goose_file;
use goose_session::SessionContext;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use crate::parquet_fixture::assert_dir_empty_or_missing;
use crate::parquet_fixture::batch_from_columns;
use crate::parquet_fixture::canonical_row_key;
use crate::parquet_fixture::collect_rows;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::sorted_canonical_rows;
use crate::parquet_fixture::write_spilled_rows;
use crate::sql_fixture::SqlFixture;
use crate::test_dir::TestDir;

fn build_sort_dataset(path: &Path, total_rows: usize) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k1", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, false),
        Field::new("payload", DataType::Variant, true),
    ]));
    let chunk = 16_384usize;
    let mut batches = Vec::new();
    let mut offset = 0usize;
    while offset < total_rows {
        let len = (total_rows - offset).min(chunk);
        let mut ids = Vec::with_capacity(len);
        let mut k1s = Vec::with_capacity(len);
        let mut tags = Vec::with_capacity(len);
        let mut vars = Vec::with_capacity(len);
        for i in offset..offset + len {
            let mix = ((i as u64).wrapping_mul(6364136223846793005).wrapping_add(1)) >> 16;
            ids.push(ScalarValue::Int64(i as i64));
            k1s.push(if i.is_multiple_of(37) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((mix % 50_000) as i64 - 25_000)
            });
            tags.push(ScalarValue::Utf8(format!(
                "sort_tag_{:06}_payload_padding",
                mix % 20_000
            )));
            vars.push(if i.is_multiple_of(29) {
                ScalarValue::Null(DataType::Variant)
            } else {
                ScalarValue::Variant(
                    parse_json(&format!(r#"{{"k":{},"s":"v{}"}}"#, mix % 997, i % 64)).unwrap(),
                )
            });
        }
        batches.push(batch_from_columns(
            &schema,
            &[&ids, &k1s, &tags, &vars],
            len,
        ));
        offset += len;
    }
    write_parquet_file(path, &schema, &batches);
}

fn build_join_datasets(left_path: &Path, right_path: &Path) {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("l_id", DataType::Int64, false),
        Field::new("l_pad", DataType::Utf8, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("rk", DataType::Int64, true),
        Field::new("r_id", DataType::Int64, false),
        Field::new("r_pad", DataType::Utf8, false),
    ]));

    let n_left = 32_000usize;
    let n_right = 32_000usize;

    let make_side = |n: usize, is_right: bool, schema: &Arc<Schema>| -> Vec<RowVector> {
        let mut out = Vec::new();
        let chunk = 8_192usize;
        let mut off = 0usize;
        while off < n {
            let len = (n - off).min(chunk);
            let mut ks = Vec::with_capacity(len);
            let mut ids = Vec::with_capacity(len);
            let mut pads = Vec::with_capacity(len);
            for i in off..off + len {
                // Include NULL keys, skewed hot keys (0..8), overlapping keys, and disjoint keys.
                let k = if i.is_multiple_of(41) {
                    ScalarValue::Null(DataType::Int64)
                } else if i.is_multiple_of(100) {
                    ScalarValue::Int64((i % 8) as i64)
                } else if is_right {
                    ScalarValue::Int64(((i % 24_000) + 4_000) as i64)
                } else {
                    ScalarValue::Int64((i % 24_000) as i64)
                };
                ks.push(k);
                ids.push(ScalarValue::Int64(i as i64));
                pads.push(ScalarValue::Utf8(format!(
                    "{}_payload_padding_for_memory_pressure_row_{i:06}_xxxxxxxxxxxx",
                    if is_right { "R" } else { "L" }
                )));
            }
            out.push(
                RowVector::new_with_rows(
                    Arc::clone(schema),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                    ],
                    len,
                )
                .unwrap(),
            );
            off += len;
        }
        out
    };

    write_parquet_file(
        left_path,
        &left_schema,
        &make_side(n_left, false, &left_schema),
    );
    write_parquet_file(
        right_path,
        &right_schema,
        &make_side(n_right, true, &right_schema),
    );
}

fn write_parquet_file(path: &Path, schema: &Schema, batches: &[RowVector]) {
    crate::parquet_fixture::write_parquet_file(path, schema, 16_384, batches);
}

#[test]
fn exact_quantiles_with_filter_replay_a_skewed_spill() {
    let dir = TestDir::new("quantile_spill");
    let path = dir.path().join("samples.parquet");
    let scratch = dir.path().join("spill");
    build_sort_dataset(&path, 40_000);
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 256,
        morsel_size: 1024,
        memory_limit_bytes: Some(256 * 1024),
        ..ExecutionConfig::default()
    })
    .with_spill_dir(scratch.clone());
    ctx.register_parquet("samples", vec![path]).unwrap();
    let (batches, profile) = run_sql_with_profile(
        &ctx,
        "SELECT MEDIAN(id) FILTER (WHERE id >= 1000), PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY -id), COUNT(*) FROM samples",
    ).unwrap();
    assert!(profile.spilled_bytes > 0);
    assert_eq!(
        collect_rows(&batches),
        vec![vec![
            ScalarValue::Float64(20_499.5),
            ScalarValue::Float64(-29_999.25),
            ScalarValue::Int64(40_000),
        ]]
    );
    let (ordered, profile) = run_sql_with_profile(
        &ctx, "SELECT MEDIAN(id),TO_JSON(ARRAY_AGG(id ORDER BY k1 DESC,id) FILTER (WHERE id<6)) FROM samples"
    ).unwrap();
    assert!(profile.spilled_bytes > 0);
    let reference = run_sql_with_profile(
        &ctx,
        "SELECT id FROM samples WHERE id<6 ORDER BY k1 DESC, id",
    )
    .unwrap()
    .0;
    let ids = collect_rows(&reference)
        .into_iter()
        .map(|v| v[0].to_string())
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        collect_rows(&ordered)[0][1],
        ScalarValue::Utf8(format!("[{ids}]"))
    );
    assert_dir_empty_or_missing(&scratch);
}

#[test]
fn float_extrema_and_quantiles_use_the_same_order_in_memory_and_on_disk() {
    let dir = TestDir::new("float_order_spill");
    let path = dir.path().join("floats.parquet");
    build_sort_dataset(&path, 12_000);
    for limit in [None, Some(256 * 1024)] {
        let mut ctx = SessionContext::with_config(ExecutionConfig {
            num_drivers: 2,
            batch_size: 256,
            morsel_size: 1024,
            memory_limit_bytes: limit,
            ..ExecutionConfig::default()
        })
        .with_spill_dir(dir.path().join("spill"));
        ctx.register_parquet("samples", vec![path.clone()]).unwrap();
        let query = "WITH x AS (SELECT id, CASE id % 5
            WHEN 0 THEN CAST('-Infinity' AS DOUBLE) WHEN 1 THEN 1.0
            WHEN 2 THEN CAST('NaN' AS DOUBLE) WHEN 3 THEN CAST('Infinity' AS DOUBLE)
            ELSE NULL END v FROM samples)";
        let run = |sql: &str, spills: bool| {
            let (batches, profile) = run_sql_with_profile(&ctx, &format!("{query} {sql}")).unwrap();
            if limit.is_some() && spills {
                assert!(profile.spilled_bytes > 0);
            }
            collect_rows(&batches)
        };
        let float = ScalarValue::Float64;
        let nan = float(f64::NAN);
        let inf = float(f64::INFINITY);
        let neg_inf = float(f64::NEG_INFINITY);
        assert_eq!(
            run(
                "SELECT PERCENTILE_CONT(0) WITHIN GROUP (ORDER BY v), PERCENTILE_CONT(1) WITHIN GROUP (ORDER BY v), MEDIAN(v),
                 PERCENTILE_CONT(1) WITHIN GROUP (ORDER BY v) FILTER (WHERE v <= CAST('Infinity' AS DOUBLE)) FROM x",
                true
            ),
            [[neg_inf.clone(), nan.clone(), inf.clone(), inf.clone()]]
        );
        assert_eq!(
            run(
                "SELECT lo, hi, prefix FROM (SELECT id, MIN(v) OVER w lo, MAX(v) OVER w hi,
                 MAX(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) prefix FROM x
                 WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) t
                 WHERE id IN (2,3) ORDER BY id",
                true
            ),
            [
                [float(1.), nan.clone(), nan.clone()],
                [inf, nan.clone(), nan]
            ]
        );
        assert_eq!(
            run(
                "SELECT MIN(DISTINCT v), MAX(DISTINCT CAST(v AS REAL)) FROM x WHERE id < 4",
                false
            ),
            [[neg_inf, ScalarValue::Float32(f32::NAN)]]
        );
    }
}

#[test]
fn external_sort_spill_matches_unlimited_oracle_and_fails_cleanly_without_scratch_dir() {
    let dir = TestDir::new("sort_spill");
    let parquet_path = dir.path().join("sort_data.parquet");
    let spill_dir = dir.path().join("spill");
    build_sort_dataset(&parquet_path, 96_000);

    let sql = "SELECT id, k1, tag, payload FROM t ORDER BY k1 DESC NULLS FIRST, tag ASC, id ASC";

    // 1. Unlimited-RAM oracle.
    let mut oracle_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: None,
        ..ExecutionConfig::default()
    });
    oracle_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let (oracle_batches, oracle_prof) = run_sql_with_profile(&oracle_ctx, sql).unwrap();
    assert_eq!(oracle_prof.spilled_bytes, 0);
    assert_eq!(oracle_prof.spill_files, 0);
    let oracle_rows = collect_rows(&oracle_batches);
    assert_eq!(oracle_rows.len(), 96_000);

    // 2. Tight memory (2 MiB) WITH spill_dir -> must spill & match oracle bit-for-bit.
    let mut spill_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    })
    .with_spill_dir(spill_dir.clone());
    spill_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let frame = spill_ctx.fixture_query(sql).unwrap();
    let mut row_index = 0;
    let mut saw_spill_files = false;
    for result in frame.execute_stream().unwrap() {
        if row_index == 0 {
            saw_spill_files =
                std::fs::read_dir(&spill_dir).is_ok_and(|mut entries| entries.next().is_some());
        }
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(batch.get_row(row), oracle_rows[row_index]);
            row_index += 1;
        }
    }
    assert_eq!(row_index, oracle_rows.len());
    assert!(
        saw_spill_files,
        "expected live sort spill files during the pull stream"
    );
    assert_dir_empty_or_missing(&spill_dir);
    let collect_error = frame.collect().unwrap_err();
    assert_eq!(collect_error.code, ErrorCode::MemoryLimitExceeded);
    assert_dir_empty_or_missing(&spill_dir);

    let copy_sql = format!(
        "COPY ({sql}) TO '{}' WITH (FORMAT PARQUET)",
        dir.path().join("sorted").display(),
    );
    let (_, spilled_prof) = run_sql_with_profile(&spill_ctx, &copy_sql).unwrap();
    assert!(
        spilled_prof.spilled_bytes > 0,
        "expected Sort to spill bytes under 2 MiB budget"
    );
    assert!(
        spilled_prof.spill_files > 0,
        "expected Sort to create spill files under 2 MiB budget"
    );
    assert!(spilled_prof.peak_memory_bytes <= 2 * 1024 * 1024);
    assert_dir_empty_or_missing(&spill_dir);

    // 3. Cancellation during external sort leaves zero leftover spill files.
    let cancel_flag = AtomicBool::new(true);
    let stmt = goose_sql::sql_to_plan(sql, &spill_ctx).unwrap();
    let goose_sql::SqlStatement::Query(logical) = stmt else {
        panic!("expected query");
    };
    let opt = spill_ctx
        .optimizer()
        .optimize_with_stats(logical, Some(&spill_ctx))
        .unwrap();
    let cat = spill_ctx.effective_catalog();
    let phys = goose_exec::PhysicalPlanner::new(spill_ctx.config(), &cat)
        .plan(&opt)
        .unwrap();
    let spill_rt: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(spill_dir.clone()));
    let exec_ctx = goose_exec::ExecutionContext::local(spill_ctx.config(), &cat)
        .with_spill_runtime(spill_rt)
        .with_cancelled(&cancel_flag);
    let cancel_err = goose_exec::execute_physical_plan(&phys, &exec_ctx).unwrap_err();
    assert_eq!(cancel_err.code, ErrorCode::Cancelled);
    drop(exec_ctx);
    assert_dir_empty_or_missing(&spill_dir);

    // 4. Tight memory (2 MiB) WITHOUT spill_dir -> strict MemoryLimitExceeded, zero disk I/O.
    let mut oom_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    });
    oom_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let err = run_sql_with_profile(&oom_ctx, sql).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
}

#[test]
fn grouped_full_join_retains_matches_and_both_unmatched_sides_across_drivers() {
    let sql = "SELECT COALESCE(l.k,r.k)%4 AS g, COUNT(*), COUNT(l.k), COUNT(r.k)
               FROM (SELECT range*2 AS k FROM range(150000)) l
               FULL JOIN (SELECT range AS k FROM range(150000)) r ON l.k=r.k
               GROUP BY 1 ORDER BY 1";
    let expected: Vec<_> = (0..4)
        .map(|g| {
            let even = g % 2 == 0;
            vec![
                g,
                if even { 75_000 } else { 37_500 },
                if even { 75_000 } else { 0 },
                37_500,
            ]
            .into_iter()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>()
        })
        .collect();
    for drivers in [1, 4] {
        let ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_morsel_size(4096)
                .with_batch_size(257),
        );
        let (batches, _) = run_sql_with_profile(&ctx, sql).unwrap();
        assert_eq!(collect_rows(&batches), expected);
    }
}

#[test]
fn grouped_outer_join_with_one_probe_row_reduces_unmatched_build_ranges() {
    let ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_morsel_size(4096)
            .with_batch_size(257),
    );
    let expected: Vec<_> = (0..4)
        .map(|g| {
            [g, 37_500, i64::from(g == 0), 37_500]
                .into_iter()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        })
        .collect();
    for join in ["RIGHT", "FULL"] {
        let sql = format!(
            "SELECT COALESCE(l.k,r.k)%4 AS g, COUNT(*), COUNT(l.k), COUNT(r.k)
             FROM (SELECT range AS k FROM range(1)) l
             {join} JOIN (SELECT range AS k FROM range(150000)) r ON l.k=r.k
             GROUP BY 1 ORDER BY 1"
        );
        let (batches, _) = run_sql_with_profile(&ctx, &sql).unwrap();
        assert_eq!(collect_rows(&batches), expected);
    }
}

#[test]
fn grace_hash_join_spill_all_six_join_types_skew_and_nulls_match_oracle() {
    let dir = TestDir::new("join_spill");
    let left_path = dir.path().join("left.parquet");
    let right_path = dir.path().join("right.parquet");
    let spill_dir = dir.path().join("spill");
    build_join_datasets(&left_path, &right_path);

    let queries = [
        (
            "inner",
            "SELECT l.l_id, r.r_id, l.lk, r.r_pad FROM l INNER JOIN r ON l.lk = r.rk",
        ),
        (
            "left",
            "SELECT l.l_id, r.r_id, l.lk, r.r_pad FROM l LEFT JOIN r ON l.lk = r.rk",
        ),
        (
            "right",
            "SELECT l.l_id, r.r_id, r.rk, r.r_pad FROM l RIGHT JOIN r ON l.lk = r.rk",
        ),
        (
            "full",
            "SELECT l.l_id, r.r_id, l.lk, r.rk, r.r_pad FROM l FULL OUTER JOIN r ON l.lk = r.rk",
        ),
        (
            "left_semi",
            "SELECT l.l_id, l.lk FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.rk = l.lk AND r.r_pad <> l.l_pad)",
        ),
        (
            "left_anti",
            "SELECT l.l_id, l.lk FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.rk = l.lk AND r.r_pad <> l.l_pad)",
        ),
    ];

    let mut oracle_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: None,
        ..ExecutionConfig::default()
    });
    oracle_ctx
        .register_parquet("l", vec![left_path.clone()])
        .unwrap();
    oracle_ctx
        .register_parquet("r", vec![right_path.clone()])
        .unwrap();

    // 1.0 MiB memory budget forces Grace Hash Join spill on the build side (including LeftSemi/
    // LeftAnti where right payload columns are pruned) while leaving ample room for each of the
    // 16 radix partitions.
    let tight_limit = 1024 * 1024;
    let mut spill_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(tight_limit),
        ..ExecutionConfig::default()
    })
    .with_spill_dir(spill_dir.clone());
    spill_ctx
        .register_parquet("l", vec![left_path.clone()])
        .unwrap();
    spill_ctx
        .register_parquet("r", vec![right_path.clone()])
        .unwrap();

    let mut oom_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(tight_limit),
        ..ExecutionConfig::default()
    });
    oom_ctx
        .register_parquet("l", vec![left_path.clone()])
        .unwrap();
    oom_ctx
        .register_parquet("r", vec![right_path.clone()])
        .unwrap();

    for (label, sql) in queries {
        let (oracle_batches, _) = run_sql_with_profile(&oracle_ctx, sql).unwrap();
        let oracle_rows = sorted_canonical_rows(&oracle_batches);

        let (spilled_batches, spilled_prof) =
            write_spilled_rows(&spill_ctx, sql, &dir.path().join(label));
        assert!(
            spilled_prof.spilled_bytes > 0 && spilled_prof.spill_files > 0,
            "expected {label} join to spill under {tight_limit}B budget, got spilled_bytes={}, spill_files={}",
            spilled_prof.spilled_bytes,
            spilled_prof.spill_files
        );
        assert_eq!(
            sorted_canonical_rows(&spilled_batches),
            oracle_rows,
            "Grace hash join mismatch on {label} join"
        );
        assert_dir_empty_or_missing(&spill_dir);

        if label == "inner" {
            let mut expected = std::collections::BTreeMap::new();
            for key in &oracle_rows {
                *expected.entry(key.as_str()).or_insert(0usize) += 1;
            }
            let frame = spill_ctx.fixture_query(sql).unwrap();
            for result in frame.execute_stream().unwrap() {
                let batch = result.unwrap().compact();
                for row in 0..batch.num_rows {
                    let key = canonical_row_key(&batch.get_row(row));
                    let count = expected.get_mut(key.as_str()).expect("unexpected join row");
                    assert!(*count > 0, "duplicate join row: {key}");
                    *count -= 1;
                }
            }
            assert!(expected.into_values().all(|count| count == 0));
            assert_dir_empty_or_missing(&spill_dir);
        }

        // Without spill_dir, the same tight budget must reject with MemoryLimitExceeded.
        let err = run_sql_with_profile(&oom_ctx, sql).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::MemoryLimitExceeded,
            "expected MemoryLimitExceeded without spill_dir on {label} join, got {err:?}"
        );
    }
}

#[test]
fn dataframe_streams_large_top_n_and_window_under_192_kib() {
    const INPUT_ROWS: i64 = 65_536;
    const FETCH: i64 = 32_768;

    let dir = TestDir::new("top_n_window_pull");
    let spill_dir = dir.path().join("spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(192 * 1024));
    let session = SessionContext::with_config(config.clone()).with_spill_dir(spill_dir.clone());
    let no_spill = SessionContext::with_config(config);

    let top_n =
        format!("SELECT range AS id FROM range({INPUT_ROWS}) ORDER BY id DESC LIMIT {FETCH}");
    let window = format!(
        "SELECT range AS id, ROW_NUMBER() OVER (ORDER BY range DESC) AS rn FROM range({INPUT_ROWS})"
    );
    for (sql, rows, width) in [(&top_n, FETCH, 1), (&window, INPUT_ROWS, 2)] {
        let frame = session.fixture_query(sql).unwrap();
        let mut stream = frame.execute_stream().unwrap();
        let mut consumed = 0;
        for result in stream.by_ref() {
            let batch = result.unwrap().compact();
            if consumed == 0 {
                assert!(
                    std::fs::read_dir(&spill_dir).is_ok_and(|mut entries| entries.next().is_some()),
                    "expected spills for {sql}"
                );
            }
            for row in 0..batch.num_rows {
                consumed += 1;
                assert_eq!(
                    batch.column(0).get_scalar(row),
                    ScalarValue::Int64(INPUT_ROWS - consumed)
                );
                if width == 2 {
                    assert_eq!(
                        batch.column(1).get_scalar(row),
                        ScalarValue::Int64(consumed)
                    );
                }
            }
        }
        drop(stream);
        assert_eq!(consumed, rows);
        assert_dir_empty_or_missing(&spill_dir);

        let error = frame.collect().unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert_dir_empty_or_missing(&spill_dir);

        let frame = no_spill.fixture_query(sql).unwrap();
        let error = match frame.execute_stream() {
            Err(error) => error,
            Ok(mut stream) => stream
                .find_map(Result::err)
                .expect("expected an execution error"),
        };
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
    }
}

#[test]
fn arrow_c_stream_pulls_spilled_sort_batches_and_releases_early() {
    const ROWS: i64 = 65_536;
    let dir = TestDir::new("arrow_pull_sort");
    let spill_dir = dir.path().join("spill");
    let session = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(128)
            .with_morsel_size(1024)
            .with_memory_limit_bytes(Some(192 * 1024)),
    )
    .with_spill_dir(spill_dir.clone());
    let sql = format!("SELECT range FROM range({ROWS}) ORDER BY range DESC");

    let mut stream = session
        .fixture_query(&sql)
        .unwrap()
        .into_arrow_c_stream()
        .unwrap();
    let get_next = stream.get_next.unwrap();
    let mut first = goose_io::ArrowArray::default();
    // SAFETY: both descriptors are valid and the output array has no allocated buffers.
    assert_eq!(unsafe { get_next(&mut stream, &mut first) }, 0);
    assert!(!first.is_released() && first.length > 0 && first.length < ROWS);
    assert!(std::fs::read_dir(&spill_dir).is_ok_and(|mut entries| entries.next().is_some()));
    drop(first);
    drop(stream);
    assert_dir_empty_or_missing(&spill_dir);

    let mut stream = session
        .fixture_query(&sql)
        .unwrap()
        .into_arrow_c_stream()
        .unwrap();
    let mut rows = 0;
    let mut batches = 0;
    loop {
        let mut output = goose_io::ArrowArray::default();
        // SAFETY: the stream is live and the output array is newly initialized.
        assert_eq!(unsafe { get_next(&mut stream, &mut output) }, 0);
        if output.is_released() {
            break;
        }
        assert!(output.length > 0 && output.length < ROWS);
        rows += output.length;
        batches += 1;
    }
    assert_eq!(rows, ROWS);
    assert!(batches > 1);
    drop(stream);
    assert_dir_empty_or_missing(&spill_dir);
}

#[test]
fn dataframe_pull_stream_obeys_the_ambient_scan_budget() {
    let tmp = TestDir::new("pull_scan_budget");
    let path = tmp.path().join("input.csv.gz");
    std::fs::write(
        &path,
        include_bytes!("../../../goose-control/tests/fixtures/events.csv.gz"),
    )
    .unwrap();
    let mut session = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(16)
            .with_morsel_size(32),
    );
    // Discover the CSV schema before entering the limit, so only the pull
    // producer can consume the scan budget exercised by this test.
    let source = goose_io::TextTableSource::open_locations_with_options(
        "events",
        vec![path.display().to_string()],
        Some(goose_io::TextFormat::Csv),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    session.register_table("events", Arc::new(source));
    let frame = session.fixture_query("SELECT * FROM events").unwrap();
    let budget = goose_vector::ScanByteBudget::new(Some(8));
    let _scope = budget.enter();
    let mut stream = frame.execute_stream().unwrap();
    let error = stream
        .find_map(Result::err)
        .expect("scan must exceed the ambient limit");
    assert_eq!(error.code, ErrorCode::QuotaExceeded);
    assert!(error.message.contains("max_scan_bytes"));
    assert!(stream.next().is_none());
}

#[test]
fn dictionary_group_counts_survive_radix_spill() {
    let dir = TestDir::new("dictionary_spill");
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("ord", DataType::Int64, false),
    ]));
    let batches: Vec<_> = (0..64)
        .map(|group| {
            let values = (0..64)
                .map(|i| ScalarValue::Utf8(format!("value_{:06}", group * 64 + i)))
                .collect::<Vec<_>>();
            let column = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(
                    Vector::from_scalars(&DataType::Utf8, &values)
                        .unwrap()
                        .to_flat(),
                ),
                indices: goose_vector::AlignedBuffer::from_slice(
                    &(0..512).map(|i| i % 64).collect::<Vec<_>>(),
                ),
                nulls: None,
            });
            let ordinals = (0..512)
                .map(|i| ScalarValue::Int64(i / 64))
                .collect::<Vec<_>>();
            let ordinals = Vector::from_scalars(&DataType::Int64, &ordinals).unwrap();
            RowVector::new(schema.clone(), vec![column, ordinals]).unwrap()
        })
        .collect();
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        memory_limit_bytes: Some(2 * 1024 * 1024),
        num_drivers: 2,
        batch_size: 512,
        ..Default::default()
    })
    .with_spill_dir(dir.path().join("scratch"));
    ctx.register_memory("encoded", schema.as_ref().clone(), batches);
    let (result, profile) = run_sql_with_profile(&ctx, "SELECT count(*),min(seq),max(seq) FROM (SELECT s,STRING_AGG(CAST(ord AS VARCHAR), ',' ORDER BY ord DESC) AS seq FROM encoded GROUP BY s) counts").unwrap();
    assert_eq!(
        collect_rows(&result),
        [vec![
            ScalarValue::Int64(4096),
            ScalarValue::Utf8("7,6,5,4,3,2,1,0".into()),
            ScalarValue::Utf8("7,6,5,4,3,2,1,0".into())
        ]]
    );
    assert!(profile.spilled_bytes > 0);
}

#[test]
fn grouped_extrema_rank_under_a_small_pool_without_spill() {
    let dir = TestDir::new("grouped_extrema");
    let path = dir.path().join("events.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let mut writer = StreamingParquetWriter::new(&path, &schema, 1024).unwrap();
    // Ascending runs evict early groups. The final row brings group two back
    // into the prefix with the largest value across all morsels.
    for batch_id in 0..32 {
        let ids = (0..1024)
            .map(|i| ScalarValue::Int64(batch_id * 1024 + i))
            .collect::<Vec<_>>();
        let mut keys = ids.clone();
        let mut values = ids;
        keys[0] = ScalarValue::Null(DataType::Int64);
        values[1] = ScalarValue::Null(DataType::Int64);
        if batch_id == 31 {
            keys[1023] = ScalarValue::Int64(2);
        }
        let cols = [&keys, &values].map(|v| Vector::from_scalars(&DataType::Int64, v).unwrap());
        writer
            .write_batch(&RowVector::new(schema.clone(), cols.to_vec()).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    let src = format!("read_parquet('{}')", path.display());
    for drivers in [1, 4] {
        let ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_memory_limit_bytes(Some(1024 * 1024)),
        )
        .with_spill_dir(dir.path().join(format!("spill_{drivers}")));
        for (agg, dir, want) in [
            (
                "MAX",
                "DESC",
                vec![(32767, Some(2)), (32766, Some(32766)), (32765, Some(32765))],
            ),
            ("MIN", "ASC", vec![(0, None), (2, Some(2)), (3, Some(3))]),
        ] {
            let sql = format!(
                "SELECT {agg}(v) AS m, id FROM {src} GROUP BY id ORDER BY m {dir} NULLS LAST LIMIT 3"
            );
            let (batches, _profile) = run_sql_with_profile(&ctx, &sql).unwrap();
            let got: Vec<_> = batches
                .iter()
                .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                .collect();
            let expected: Vec<_> = want
                .into_iter()
                .map(|(v, k)| {
                    vec![
                        ScalarValue::Int64(v),
                        k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                    ]
                })
                .collect();
            assert_eq!(got, expected);
        }
    }
}

#[test]
fn grouped_extrema_handle_nulls_ties_and_projection() {
    let ctx = SessionContext::new();
    let source = "(VALUES (1,NULL),(2,NULL),(3,0),(2,0),(3,-1),(1,8),(NULL,8),(4,NULL)) AS t(k,v)";
    let prefix = format!("SELECT MAX(v) AS m, k FROM {source} GROUP BY k");
    let top = ctx
        .fixture_query(&format!("{prefix} ORDER BY m DESC NULLS LAST LIMIT 3"))
        .unwrap();
    let rows: Vec<_> = top
        .collect()
        .unwrap()
        .into_iter()
        .flat_map(|batch| {
            (0..batch.num_rows)
                .map(|i| batch.get_row(i))
                .collect::<Vec<_>>()
        })
        .collect();
    let maxes: Vec<_> = rows.iter().map(|r| r[0].as_integer()).collect();
    assert_eq!(maxes, [Some(8), Some(8), Some(0)]);
    let top_keys: std::collections::HashSet<_> =
        rows[..2].iter().map(|r| r[1].as_integer()).collect();
    assert_eq!(top_keys, std::collections::HashSet::from([Some(1), None]));
    assert!(matches!(rows[2][1].as_integer(), Some(2 | 3)));
    for order in [
        "m DESC NULLS FIRST",
        "m ASC NULLS LAST",
        "m DESC NULLS LAST, k DESC",
    ] {
        let q = ctx
            .fixture_query(&format!("{prefix} ORDER BY {order} LIMIT 3"))
            .unwrap();
        let out = q.collect().unwrap();
        let count: usize = out.iter().map(|b| b.num_rows).sum();
        assert_eq!(count, 3);
    }
}

#[test]
fn complete_group_ranking_merges_late_contributions_and_breaks_ties() {
    for drivers in [1, 4] {
        let ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(drivers));
        for (aggregate, first, expected) in [
            ("COUNT(*)", "a", 2),
            ("COUNT(v)", "b", 2),
            ("SUM(v)", "b", 11),
        ] {
            let sql = format!(
                "SELECT {aggregate} AS score, k FROM (VALUES ('a', 2), ('z', 4), ('b', 1), ('a', NULL), ('b', 10)) AS t(k,v) GROUP BY k ORDER BY score DESC, k ASC LIMIT 1"
            );
            let (batches, _profile) = run_sql_with_profile(&ctx, &sql).unwrap();
            let result = batches[0].get_row(0);
            assert_eq!(result[0].as_integer(), Some(expected));
            assert_eq!(result[1], ScalarValue::Utf8(first.into()));
        }
    }
}

#[test]
fn complete_group_ranking_keeps_late_contributions_in_memory_and_on_disk() {
    let dir = TestDir::new("complete_groups_spill");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batches: Vec<_> = (0..48)
        .map(|batch| {
            let keys: Vec<_> = (0..1024)
                .map(|row| ScalarValue::Int64((batch % 16) * 1024 + row))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &keys).unwrap();
            RowVector::new_with_rows(schema.clone(), vec![column.clone(), column], keys.len())
                .unwrap()
        })
        .collect();
    for (limit, spills) in [
        (None, false),
        (Some(64 << 20), false),
        (Some(1 << 20), true),
    ] {
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(limit);
        let mut ctx = SessionContext::with_config(config);
        if limit.is_some() {
            ctx = ctx.with_spill_dir(dir.path().join("scratch"));
        }
        ctx.register_memory("t", (*schema).clone(), batches.clone());
        let sql = "SELECT k, SUM(v) AS score, count(*) AS n FROM t GROUP BY k ORDER BY score DESC, k ASC LIMIT 10";
        let (batches, profile) = run_sql_with_profile(&ctx, sql).unwrap();
        assert_eq!(profile.spill_files > 0, spills);
        let got: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        let want: Vec<_> = (16374..16384)
            .rev()
            .map(|k| {
                vec![
                    ScalarValue::Int64(k),
                    ScalarValue::Int64(3 * k),
                    ScalarValue::Int64(3),
                ]
            })
            .collect();
        assert_eq!(got, want);
    }
}

#[test]
fn derived_window_prunes_before_exhausting_small_pool() {
    let ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_memory_limit_bytes(Some(15 * 1024 * 1024)),
    );
    let sampled = ctx
        .fixture_query("SELECT COUNT(*) FROM range(200000) TABLESAMPLE SYSTEM(17 ROWS) AS picked")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(collect_rows(&sampled), [vec![ScalarValue::Int64(17)]]);
    let wide = ctx.fixture_query("SELECT i,payload FROM (SELECT i,payload,ROW_NUMBER() OVER (PARTITION BY i%4 ORDER BY i DESC) AS rn FROM (SELECT i, concat(repeat('x',512),CAST(i AS VARCHAR)) AS payload FROM range(90000) t(i)) base) ranked WHERE rn<=1 ORDER BY i").unwrap().collect().unwrap();
    let expected = (89996..90000)
        .map(|i| {
            [
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("{}{i}", "x".repeat(512))),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(collect_rows(&wide), expected);
    let rows = collect_rows(&ctx.fixture_query("SELECT i,rn FROM (SELECT i,ROW_NUMBER() OVER (PARTITION BY i%4 ORDER BY i DESC) AS rn FROM range(210000) t(i)) ranked WHERE rn<=2 ORDER BY i").unwrap().collect().unwrap());
    assert_eq!(rows.len(), 8);
    for (n, row) in rows.iter().enumerate() {
        assert_eq!(
            row,
            [
                ScalarValue::Int64(209992 + n as i64),
                ScalarValue::Int64(if n < 4 { 2 } else { 1 })
            ]
            .as_slice()
        );
    }
}

#[test]
fn materialized_cte_replays_spilled_batches_under_each_reference_schema() {
    let dir = TestDir::new("cte_spill");
    let limit = 256 * 1024;
    let ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(256)
            .with_morsel_size(1024)
            .with_memory_limit_bytes(Some(limit)),
    )
    .with_spill_dir(dir.path());
    let sql = "WITH c AS MATERIALIZED (SELECT i FROM range(100000) t(i))
        SELECT SUM(x) FROM c AS a(x)
        UNION ALL SELECT SUM(y) FROM c AS b(y) WHERE y % 2 = 0";
    for _ in 0..2 {
        let (batches, profile) = run_sql_with_profile(&ctx, sql).unwrap();
        let mut rows = collect_rows(&batches);
        rows.sort_by_key(|r| r[0].as_integer());
        assert_eq!(
            rows,
            [
                [ScalarValue::Int64(2_499_950_000)],
                [ScalarValue::Int64(4_999_950_000)],
            ]
        );
        assert!(profile.spilled_bytes > 0);
        assert!(profile.spill_files > 0);
        assert!(profile.peak_memory_bytes <= limit as u64);
        assert_dir_empty_or_missing(dir.path());
    }
}

#[test]
fn anti_join_returns_unmatched_keys_after_reusing_a_filtered_cte() {
    let dir = TestDir::new("shared_anti_filter");
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    for (table, column, values) in [
        ("parent", "k", (0..512).collect::<Vec<i64>>()),
        (
            "purchases",
            "fk",
            (0..8192).map(|i| (i % 1024) * 4).collect(),
        ),
    ] {
        let schema = Schema::new(vec![Field::new(column, DataType::Int64, false)]);
        let path = dir.path().join(format!("{table}.parquet"));
        let values: Vec<_> = values.into_iter().map(ScalarValue::Int64).collect();
        let batch = batch_from_columns(&schema, &[&values], values.len());
        crate::parquet_fixture::write_parquet_file(&path, &schema, 1024, &[batch]);
        ctx.register_parquet(table, vec![path]).unwrap();
    }
    let sql = "WITH c AS MATERIALIZED (SELECT k FROM parent WHERE k % 2 = 0)
        SELECT k FROM c AS p WHERE k > (SELECT AVG(k) FROM c)
        AND NOT EXISTS (SELECT 1 FROM purchases s WHERE s.fk = p.k) ORDER BY k";
    let batches = ctx.fixture_query(sql).unwrap().collect().unwrap();
    let expected = (258..512)
        .step_by(4)
        .map(|k| [ScalarValue::Int64(k)])
        .collect::<Vec<_>>();
    assert_eq!(collect_rows(&batches), expected);
}

fn file_uri_for_dir(dir: &Path) -> String {
    let normalized = dir.to_string_lossy().replace('\\', "/");
    if normalized.starts_with('/') {
        format!("file://{normalized}")
    } else {
        format!("file:///{normalized}")
    }
}

#[test]
fn diskless_object_store_spill_sort_and_grace_join_match_unlimited_oracle() {
    let dir = TestDir::new("diskless_remote_spill");
    let sort_path = dir.path().join("sort.parquet");
    let left_path = dir.path().join("left.parquet");
    let right_path = dir.path().join("right.parquet");
    let remote_dir = dir.path().join("remote_spill_bucket");
    std::fs::create_dir_all(&remote_dir).unwrap();
    let remote_uri = file_uri_for_dir(&remote_dir);

    build_sort_dataset(&sort_path, 96_000);
    build_join_datasets(&left_path, &right_path);

    let mut oracle_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: None,
        ..ExecutionConfig::default()
    });
    oracle_ctx
        .register_parquet("t_sort", vec![sort_path.clone()])
        .unwrap();
    oracle_ctx
        .register_parquet("t_left", vec![left_path.clone()])
        .unwrap();
    oracle_ctx
        .register_parquet("t_right", vec![right_path.clone()])
        .unwrap();

    // Diskless context: NO `with_spill_dir`, ONLY `with_remote_spill_uri`!
    let mut diskless_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    })
    .with_remote_spill_uri(remote_uri);
    assert!(diskless_ctx.spill_dir().is_none());
    diskless_ctx
        .register_parquet("t_sort", vec![sort_path])
        .unwrap();
    diskless_ctx
        .register_parquet("t_left", vec![left_path])
        .unwrap();
    diskless_ctx
        .register_parquet("t_right", vec![right_path])
        .unwrap();

    let sort_sql = "SELECT id, k1, tag FROM t_sort ORDER BY k1 DESC NULLS LAST, id ASC";
    let (oracle_sort, _) = run_sql_with_profile(&oracle_ctx, sort_sql).unwrap();
    let oracle_sort_rows = collect_rows(&oracle_sort);
    let sort_frame = diskless_ctx.fixture_query(sort_sql).unwrap();
    let mut row_index = 0usize;
    let mut saw_remote_objects = false;
    for result in sort_frame.execute_stream().unwrap() {
        if row_index == 0 {
            saw_remote_objects = remote_dir.join("spill").exists();
        }
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(batch.get_row(row), oracle_sort_rows[row_index]);
            row_index += 1;
        }
    }
    assert_eq!(row_index, oracle_sort_rows.len());
    assert!(
        saw_remote_objects,
        "diskless sort must spill into remote object storage"
    );

    let join_sql = "SELECT l.l_id, r.r_id, l.lk FROM t_left l INNER JOIN t_right r ON l.lk = r.rk";
    let (oracle_join, _) = run_sql_with_profile(&oracle_ctx, join_sql).unwrap();
    let join_frame = diskless_ctx.fixture_query(join_sql).unwrap();
    let diskless_join: Vec<RowVector> = join_frame
        .execute_stream()
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        sorted_canonical_rows(&diskless_join),
        sorted_canonical_rows(&oracle_join)
    );
}

#[test]
fn tiered_local_to_remote_overflow_sql_matches_unlimited_oracle() {
    let dir = TestDir::new("tiered_sql_overflow");
    let sort_path = dir.path().join("sort.parquet");
    let local_dir = dir.path().join("local_spill");
    let remote_dir = dir.path().join("remote_spill");
    std::fs::create_dir_all(&remote_dir).unwrap();
    let remote_uri = file_uri_for_dir(&remote_dir);
    build_sort_dataset(&sort_path, 96_000);

    // Install a tight local device cap (256 KiB) on an isolated host GlobalContext so
    // external sort fills local scratch first and overflows the remainder to remote storage.
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let gov = Arc::new(goose_io::SpillGovernor::with_policy(
        goose_io::SpillCapacityPolicy::explicit(Some(256 * 1024), 0),
    ));
    let io = Arc::new(goose_io::IoGlobalContext::default().with_spill_governor(gov));
    host.set_extension(io);
    let _host_guard = host.enter();

    let mut oracle_ctx = SessionContext::with_config_for_host(
        ExecutionConfig {
            num_drivers: 2,
            batch_size: 4_096,
            morsel_size: 8_192,
            memory_limit_bytes: None,
            ..ExecutionConfig::default()
        },
        Arc::clone(&host),
    );
    oracle_ctx
        .register_parquet("t_sort", vec![sort_path.clone()])
        .unwrap();

    let mut tiered_ctx = SessionContext::with_config_for_host(
        ExecutionConfig {
            num_drivers: 2,
            batch_size: 4_096,
            morsel_size: 8_192,
            memory_limit_bytes: Some(2 * 1024 * 1024),
            ..ExecutionConfig::default()
        },
        Arc::clone(&host),
    )
    .with_spill_dir(local_dir.clone())
    .with_remote_spill_uri(remote_uri);
    tiered_ctx
        .register_parquet("t_sort", vec![sort_path])
        .unwrap();

    let sql = "SELECT id, k1, tag FROM t_sort ORDER BY k1 ASC NULLS FIRST, id DESC";
    let (oracle_batches, _) = run_sql_with_profile(&oracle_ctx, sql).unwrap();
    let oracle_rows = collect_rows(&oracle_batches);

    let frame = tiered_ctx.fixture_query(sql).unwrap();
    let mut row_index = 0usize;
    let mut saw_local_spill = false;
    let mut saw_remote_overflow = false;
    for result in frame.execute_stream().unwrap() {
        if row_index == 0 {
            saw_local_spill =
                std::fs::read_dir(&local_dir).is_ok_and(|mut entries| entries.next().is_some());
            saw_remote_overflow = remote_dir.join("spill").exists();
        }
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(batch.get_row(row), oracle_rows[row_index]);
            row_index += 1;
        }
    }
    assert_eq!(row_index, oracle_rows.len());
    assert!(
        saw_local_spill,
        "tiered sort must utilize local scratch first"
    );
    assert!(
        saw_remote_overflow,
        "tiered sort must overflow past 256 KiB local cap into remote storage"
    );
    assert_dir_empty_or_missing(&local_dir);
}

#[test]
fn tight_budget_wide_count_distinct_spills_stacked_hash_aggs() {
    use goose_dataframe::Database;

    let dir = TestDir::new("wide_count_distinct_spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(2048)
        .with_batch_size(1024)
        .with_memory_limit_bytes(Some(4 * 1024 * 1024));
    let db = Database::from_context(SessionContext::with_config(config).with_spill_dir(dir.path()));

    let parquet_path = dir.path().join("wide_keys.parquet");
    let copy_sql = format!(
        "COPY (
            SELECT
                concat('grp_', cast(100000 + (i % 12000) as varchar), '_', repeat('k', 180)) AS grp_key,
                concat('dv_', cast(100000 + (i % 9000) as varchar), '_', repeat('d', 40)) AS distinct_val,
                (i % 100) + 1 AS amt
            FROM generate_series(1, 24000) AS t(i)
        ) TO '{}' WITH (FORMAT PARQUET)",
        parquet_path.display()
    );
    db.query(&copy_sql, &[])
        .unwrap()
        .collect_with_profile()
        .unwrap();

    let sql = format!(
        "SELECT
            COUNT(*) AS num_groups,
            SUM(cnt) AS total_rows,
            SUM(sum_amt) AS total_amt,
            SUM(d_vals) AS sum_distinct
        FROM (
            SELECT
                grp_key,
                COUNT(*) AS cnt,
                SUM(amt) AS sum_amt,
                COUNT(DISTINCT distinct_val) AS d_vals
            FROM read_parquet('{}')
            GROUP BY grp_key
        ) sub",
        parquet_path.display()
    );

    // Confirm the optimizer plans the stacked ExpandExec -> HashAgg -> HashAgg topology.
    let (explain_batches, _) = db
        .query(&format!("EXPLAIN {sql}"), &[])
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let explain: String = explain_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)[0].to_string()))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain.contains("ExpandExec"),
        "expected ExpandExec in:\n{explain}"
    );
    assert!(
        explain.matches("HashAggExec").count() >= 2,
        "expected stacked HashAggExec in:\n{explain}"
    );

    let (batches, profile) = db.query(&sql, &[]).unwrap().collect_with_profile().unwrap();
    assert!(
        profile.spilled_bytes > 0,
        "expected tight 4 MiB pool to force spill on wide stacked COUNT(DISTINCT)"
    );
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            let dense = b.compact();
            (0..dense.num_rows)
                .map(|r| {
                    dense
                        .columns
                        .iter()
                        .map(|c| c.get_scalar(r))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(rows.len(), 1);
    // 24,000 rows over 12,000 grp_keys (2 rows/group); lcm(12000, 9000) = 36000 > 24000,
    // so every row has a distinct (grp_key, distinct_val) pair -> sum_distinct = 24,000.
    // SUM((i % 100) + 1) for i in 1..=24000 = 240 * (100 * 101 / 2) = 1,212,000.
    assert_eq!(
        rows[0],
        vec![
            ScalarValue::Int64(12_000),
            ScalarValue::Int64(24_000),
            ScalarValue::Int64(1_212_000),
            ScalarValue::Int64(24_000),
        ]
    );
}

/// Rows in `customers`, `facts` and `returns`.
type TableRows = [i64; 3];

fn write_stacked_join_tables(
    dir: &Path,
    [customers, facts, returns]: TableRows,
) -> Vec<(&'static str, Arc<GooseTableSource>)> {
    let table = |name: &'static str, columns: &[&str], rows: i64, row: &dyn Fn(i64) -> Vec<i64>| {
        let fields = columns
            .iter()
            .map(|column| Field::new(*column, DataType::Int64, false))
            .collect();
        let schema = Schema::new(fields);
        let mut values = vec![Vec::new(); columns.len()];
        for i in 0..rows {
            for (column, value) in values.iter_mut().zip(row(i)) {
                column.push(ScalarValue::Int64(value));
            }
        }
        let path = dir.join(format!("{name}.goose"));
        // Small stripes keep the scans well inside the memory budget of the joins.
        let options = GooseWriteOptions {
            stripe_rows: Some(512),
            ..Default::default()
        };
        write_goose_file(
            &path,
            &schema,
            &[crate::parquet_fixture::make_batch(&schema, values)],
            options,
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
        let source =
            GooseTableSource::open_location(name, path.to_str().unwrap(), Default::default());
        (name, Arc::new(source.unwrap()))
    };
    // Some keys on each side have no match, and three returns share each fact.
    let keys = customers * 6 / 5;
    vec![
        table("customers", &["id", "nation"], customers, &|i| {
            vec![i, i % 25]
        }),
        table("facts", &["id", "cust", "day", "qty"], facts, &|i| {
            vec![i, i * 7919 % keys, i * 31 % 365, i * 17 % 60]
        }),
        table(
            "returns",
            &["fact_id", "cust", "day", "amount"],
            returns,
            &|i| {
                let fact = i / 3 * 13 % (facts * 6 / 5);
                vec![fact, i * 101 % keys, i * 37 % 365, i * 53 % 500]
            },
        ),
    ]
}

/// A worker reads the exchange behind each join build once. When one of the stacked
/// builds spills, the rows already read for the others must still reach the result.
#[test]
fn stacked_joins_keep_every_match_when_an_exchange_build_spills() {
    let cases: [(TableRows, &str); 2] = [
        (
            [30_000, 140_000, 12_000],
            "SELECT c.nation AS k, COUNT(f.id), SUM(f.qty), COUNT(*)
             FROM customers c
             LEFT JOIN facts f ON f.cust = c.id AND f.qty > 52
             LEFT JOIN returns r ON r.fact_id = f.id
             GROUP BY c.nation ORDER BY k LIMIT 3",
        ),
        (
            [2_000, 30_000, 1_500],
            "SELECT COUNT(*), SUM(r.amount), MIN(r.fact_id)
             FROM returns r
             WHERE EXISTS (SELECT 1 FROM facts f1 WHERE f1.cust = r.cust AND f1.day > r.day)
               AND NOT EXISTS (SELECT 1 FROM facts f2
                               WHERE f2.cust = r.cust AND f2.day > r.day AND f2.qty > 6)
               AND r.amount < 210",
        ),
    ];
    for (rows, sql) in cases {
        let dir = TestDir::new("stacked_join_spill");
        let spill_dir = dir.path().join("spill");
        let tables = write_stacked_join_tables(dir.path(), rows);
        let context = |config: ExecutionConfig| {
            let mut ctx = SessionContext::with_config(config).with_spill_dir(&spill_dir);
            for (name, source) in &tables {
                ctx.register_table(*name, source.clone());
            }
            ctx
        };
        let reference = context(ExecutionConfig::default().with_num_drivers(1));
        let (expected, _) = run_sql_with_profile(&reference, sql).unwrap();
        let expected = collect_rows(&expected);
        for drivers in [1, 2] {
            let mut config = ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(1024)
                .with_morsel_size(2048)
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
            config.memory_limit_bytes = Some(2 << 20);
            let ctx = context(config);
            let (mut completed, mut refused) = (0, 0);
            while completed < 20 {
                match run_sql_with_profile(&ctx, sql) {
                    Ok((batches, profile)) => {
                        assert_eq!(collect_rows(&batches), expected, "drivers={drivers}\n{sql}");
                        assert!(profile.spilled_bytes > 0, "drivers={drivers}\n{sql}");
                        completed += 1;
                    }
                    // Both workers draw on the same 2 MiB, so an unlucky interleaving may
                    // refuse a run. It must never return other rows.
                    Err(err) => {
                        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded, "{err:?}");
                        refused += 1;
                        assert!(refused < 20, "drivers={drivers}\n{sql}");
                    }
                }
            }
        }
        assert_dir_empty_or_missing(&spill_dir);
    }
}
