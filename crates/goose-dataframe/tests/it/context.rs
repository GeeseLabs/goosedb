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

use goose_dataframe::context::*;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::prelude::*;
use crate::sql_fixture::SqlFixture;

#[test]
fn join_assessment_only_measures_when_requested() {
    let ctx = SessionContext::new();
    let sql = "SELECT * FROM (VALUES (1), (2), (3)) t(i) ORDER BY i";
    assert!(ctx.assess_join_estimates(sql, false).unwrap().1.is_none());
    let (_, measured) = ctx.assess_join_estimates(sql, true).unwrap();
    let measured = measured.unwrap();
    assert_eq!(measured.max_q_error, Some(1.));
    assert_eq!(measured.bound_violations, 0);
    assert!(measured.matched > 0 && measured.matched <= measured.operators);
}

#[test]
fn explain_analyze_reports_matched_cardinality_and_maximum() {
    let mut ctx = SessionContext::new();
    let SqlOutput::Explain(text) = ctx
        .fixture_output("EXPLAIN ANALYZE SELECT * FROM (VALUES (1), (2), (3)) t(i) ORDER BY i")
        .unwrap()
    else {
        panic!("expected profile")
    };
    assert!(text.contains("estimated=3 actual=3 q_error=1"), "{text}");
    assert!(text.contains("max_q_error=1 matched="), "{text}");
    let SqlOutput::Explain(empty) = ctx
        .fixture_output("EXPLAIN ANALYZE SELECT i FROM (VALUES (1), (2), (3)) t(i) WHERE i < 0")
        .unwrap()
    else {
        panic!("expected profile")
    };
    assert!(empty.contains("actual=0 q_error="), "{empty}");
    assert!(!empty.contains("q_error=inf"), "{empty}");
    let zeros = empty
        .lines()
        .find_map(|line| line.split_once("zero_actual="))
        .and_then(|(_, count)| count.parse::<usize>().ok());
    assert!(zeros.is_some_and(|count| count > 0), "{empty}");
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    for (name, keys) in [("lhs", vec![1, 2, 3]), ("rhs", vec![2, 3, 4])] {
        let values = keys.into_iter().map(ScalarValue::Int64).collect::<Vec<_>>();
        let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
        ctx.register_memory(name, schema.clone(), vec![batch]);
    }
    let SqlOutput::Explain(join) = ctx
        .fixture_output("EXPLAIN ANALYZE SELECT lhs.k FROM lhs JOIN rhs ON lhs.k = rhs.k")
        .unwrap()
    else {
        panic!("expected profile")
    };
    assert!(
        join.split("HashJoinExec").last().is_some_and(|part| part
            .lines()
            .take_while(|line| !line.contains("── ["))
            .any(|line| line.contains(" actual=2 q_error="))),
        "{join}"
    );
    let SqlOutput::Explain(verbose) = ctx
        .fixture_output("EXPLAIN ANALYZE VERBOSE SELECT lhs.k FROM lhs JOIN rhs ON lhs.k = rhs.k")
        .unwrap()
    else {
        panic!("expected verbose profile")
    };
    for reference in verbose
        .lines()
        .filter(|line| line.starts_with("executed scan "))
    {
        let (_, id) = reference.split_once("operator=").unwrap();
        assert!(
            verbose
                .lines()
                .any(|line| line.contains(id) && line.contains("ScanExec")),
            "{verbose}"
        );
    }
    assert_eq!(verbose.matches("executed scan ").count(), 2, "{verbose}");
    assert!(!join.contains("join component="), "{join}");
    let SqlOutput::Explain(repeated) = ctx
        .fixture_output("EXPLAIN ANALYZE VERBOSE SELECT l.k FROM lhs l JOIN lhs r ON l.k = r.k")
        .unwrap()
    else {
        panic!("expected self-join profile")
    };
    assert!(!repeated.contains("executed scan "), "{repeated}");
}

#[test]
fn single_table_goose_files_and_directory_datasets_round_trip() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("events.goose");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id, upper('one') AS label UNION ALL SELECT 2, 'two') TO '{}' WITH (FORMAT GOOSE)",
        path.display()
    ))
    .unwrap();
    let SqlOutput::Rows {
        schema, batches, ..
    } = ctx
        .fixture_output(&format!("DESCRIBE '{}'", path.display()))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(schema.field(0).name, "column_name");
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 2);
    // Single `.goose` files reject overwrite=false when existing, and overwrite=true replaces.
    assert!(
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT 9::BIGINT AS id, 'new' AS label) TO '{}' WITH (FORMAT GOOSE, OVERWRITE FALSE)",
            path.display()
        ))
        .is_err()
    );
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 9::BIGINT AS id, 'new' AS label) TO '{}' WITH (FORMAT GOOSE, OVERWRITE TRUE)",
        path.display()
    ))
    .unwrap();
    assert_eq!(
        ctx.fixture_query(&format!("SELECT id FROM '{}'", path.display()))
            .unwrap()
            .collect()
            .unwrap()[0]
            .get_row(0),
        [ScalarValue::Int64(9)]
    );

    // Multi-part `.goose` directory datasets support INSERT INTO append + direct directory scans.
    let ds_dir = dir.join("exported");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE exported USING GOOSE LOCATION '{}' AS SELECT id FROM '{}'",
        ds_dir.display(),
        path.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO exported SELECT 10::BIGINT AS id")
        .unwrap();
    assert_eq!(
        ctx.fixture_query(&format!("SELECT sum(id) FROM '{}'", ds_dir.display()))
            .unwrap()
            .collect()
            .unwrap()[0]
            .get_row(0),
        [ScalarValue::Int64(19)]
    );
    drop(ctx);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn generated_ranges_and_scalar_values() {
    let ctx = SessionContext::new();
    let rows = |sql| {
        ctx.fixture_query(sql)
            .unwrap()
            .collect()
            .unwrap()
            .into_iter()
            .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
            .collect::<Vec<_>>()
    };
    let numbers = |values: &[i64]| {
        values
            .iter()
            .map(|&v| vec![ScalarValue::Int64(v)])
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows("SELECT id FROM range(5, -2, -2) AS t(id) ORDER BY id"),
        numbers(&[-1, 1, 3, 5])
    );
    assert_eq!(
        rows("SELECT generate_series FROM generate_series(2) ORDER BY 1"),
        numbers(&[0, 1, 2])
    );
    assert!(rows("SELECT * FROM range(8, 0)").is_empty());
    assert_eq!(
        rows("SELECT count(*) FROM range(100000)"),
        numbers(&[100000])
    );
    assert_eq!(
        rows(
            "SELECT EXTRACT(DAY FROM t) FROM generate_series(TIMESTAMP '2024-01-31 07:30:00', TIMESTAMP '2024-04-30 07:30:00', INTERVAL '1 month') AS series(t) ORDER BY t"
        ),
        [31, 29, 31, 30].map(|d| vec![ScalarValue::Int32(d)])
    );
    assert_eq!(
        rows(
            "SELECT EXTRACT(HOUR FROM t) FROM range(TIMESTAMP '2024-01-01 01:00:00', TIMESTAMP '2024-01-01 06:00:00', INTERVAL 2 HOUR) r(t) ORDER BY t"
        ),
        numbers(&[1, 3, 5])
    );
    assert_eq!(
        rows(
            "SELECT column1 FROM (VALUES (4 + 5), (4::BIGINT), (CASE WHEN true THEN 2 ELSE 5 END)) v ORDER BY 1"
        ),
        numbers(&[2, 4, 9])
    );
    assert_eq!(
        rows("SELECT column1['answer']::BIGINT FROM (VALUES (PARSE_JSON('{\"answer\":42}'))) v"),
        numbers(&[42])
    );
    assert_eq!(
        rows(
            "SELECT EXTRACT(HOUR FROM t) FROM generate_series(TIMESTAMP '2024-01-01 05:00:00', TIMESTAMP '2024-01-01 01:00:00', -INTERVAL 2 HOUR) r(t) ORDER BY t"
        ),
        numbers(&[1, 3, 5])
    );
    assert!(ctx.fixture_query("SELECT * FROM range(1, 4, 0)").is_err());
    assert!(
        ctx.fixture_query(
            "SELECT * FROM generate_series(-9223372036854775808::BIGINT, 9223372036854775807)"
        )
        .is_err()
    );
}

#[test]
fn arrow_import_counts_existing_memory_tables_before_registering() {
    let config = ExecutionConfig::default().with_memory_limit_bytes(Some(12 << 10));
    let mut session = SessionContext::with_config(config);
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let values = (0..1024).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = || {
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap()
    };
    session.register_memory("existing", (*schema).clone(), vec![batch()]);
    let mut stream = goose_io::export_arrow_stream((*schema).clone(), vec![batch()]);
    // SAFETY: The stream is initialized by the exporter and ownership is transferred here.
    let error = unsafe { session.register_arrow_c_stream("over_limit", &mut stream) }.unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(stream.is_released());
    assert!(session.fixture_query("SELECT n FROM existing").is_ok());
    assert!(session.fixture_query("SELECT n FROM over_limit").is_err());
}

#[test]
fn temp_table_lifecycle_reorders_values_and_respects_memory_limit() {
    let mut ctx = SessionContext::with_config(
        ExecutionConfig::default().with_memory_limit_bytes(Some(64 << 10)),
    );
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE t(a BIGINT NOT NULL, b VARCHAR);
         CREATE TEMPORARY TABLE IF NOT EXISTS t(a INT);
         INSERT INTO t(b, a) VALUES (upper('goose'), 20 + 22), ('second', 3);",
    )
    .unwrap();
    let out = ctx
        .fixture_query("SELECT * FROM t ORDER BY a")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(
        out[0].get_row(1),
        vec![ScalarValue::Int64(42), ScalarValue::Utf8("GOOSE".into())]
    );
    assert!(
        ctx.execute_etl_sql("INSERT INTO t VALUES (NULL, 'bad')")
            .is_err()
    );
    assert!(
        ctx.execute_etl_sql("INSERT INTO t SELECT id, 'large' FROM range(20000) r(id)")
            .is_err()
    );
    assert!(
        ctx.execute_etl_sql("CREATE TEMP TABLE invalid(a INT) LOCATION '/tmp/x'")
            .is_err()
    );
    assert!(
        ctx.execute_etl_sql("CREATE TEMP TABLE invalid(a INT) USING parquet")
            .is_err()
    );
    assert!(
        ctx.execute_etl_sql("CREATE TEMP TABLE invalid(a INT) PARTITION BY (a)")
            .is_err()
    );
    ctx.execute_etl_sql(
        "INSERT OVERWRITE t SELECT 7, 'small'; CREATE OR REPLACE TEMP TABLE t AS SELECT a FROM t;",
    )
    .unwrap();
    let out = ctx
        .fixture_query("SELECT * FROM t")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(out[0].get_row(0), vec![ScalarValue::Int64(7)]);
    let SqlOutput::Rows { batches, .. } = ctx.fixture_output("SHOW TABLES").unwrap() else {
        panic!()
    };
    assert_eq!(batches[0].get_row(0)[0], ScalarValue::Utf8("t".into()));
    assert_eq!(
        batches[0].get_row(0)[1],
        ScalarValue::Utf8("default".into())
    );
    ctx.execute_etl_sql("DROP TEMP TABLE t; DROP TEMPORARY TABLE IF EXISTS t;")
        .unwrap();
    assert!(ctx.fixture_query("SELECT * FROM t").is_err());
}

#[test]
fn corrupt_text_directory_preserves_open_error() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("broken.csv"), "id\n\"unfinished").unwrap();
    let ctx = SessionContext::new();
    let name = dir.to_str().unwrap();
    let errors = [
        ctx.fixture_table(name).err().unwrap(),
        ctx.fixture_query(&format!("SELECT * FROM \"{name}\""))
            .err()
            .unwrap(),
    ];
    for error in errors {
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
        assert!(error.message.contains("CSV"));
    }
    std::fs::remove_dir_all(dir).unwrap();
}
#[test]
fn session_context_drop_table_purge_deletes_owned_files_preserves_siblings_and_rejects_opaque() {
    let dir = std::env::temp_dir().join(format!("goose_ctx_purge_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let csv_a = dir.join("a.csv");
    let csv_b = dir.join("b.csv");
    let sibling = dir.join("keep_me.txt");
    std::fs::write(&csv_a, "id\n1\n").unwrap();
    std::fs::write(&csv_b, "id\n2\n").unwrap();
    std::fs::write(&sibling, "precious").unwrap();

    let mut ctx = SessionContext::new();
    let text_src = Arc::new(
        goose_io::TextTableSource::open_paths("multi_csv", vec![csv_a.clone(), csv_b.clone()])
            .unwrap(),
    );
    // Registered as read-only TableSource (no sink_target): PURGE must still delete ONLY its
    // two files and keep the shared parent directory & sibling intact.
    ctx.register_table("multi_csv", text_src);
    ctx.execute_etl_sql("DROP TABLE multi_csv PURGE").unwrap();
    assert!(!csv_a.exists());
    assert!(!csv_b.exists());
    assert!(sibling.exists());

    // An opaque custom TableSource must reject PURGE instead of falsely succeeding.
    struct DummySource(Schema);
    impl TableSource for DummySource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "opaque"
        }
        fn schema(&self) -> &Schema {
            &self.0
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            None
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<
            (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
            goose_io::IoError,
        > {
            Ok((vec![], Default::default()))
        }
        fn read_morsel(
            &self,
            _morsel: &goose_vector::IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            Ok(vec![])
        }
    }
    ctx.register_table("opaque", Arc::new(DummySource(Schema::empty())));
    let err = ctx.execute_etl_sql("DROP TABLE opaque PURGE").unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
    assert!(ctx.fixture_table("opaque").is_ok());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_queries_keep_separate_flow_traces() {
    let dir = crate::test_dir::TestDir::new("flow");
    let path = dir.join("nested/trace.jsonl");
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_FLOW_SAMPLE_MS", "1000")
        .env("GOOSE_FLOW_SAMPLE_OUT", &path)
        .build();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let ctx = SessionContext::new().with_global_context(host.clone());
                start.wait();
                ctx.fixture_query("SELECT 1").unwrap().collect().unwrap();
            });
        }
    });
    assert!(path.is_file());
    let traces: Vec<_> = std::fs::read_dir(dir.join("nested")).unwrap().collect();
    assert_eq!(traces.len(), 2);
    for trace in traces {
        let content = std::fs::read_to_string(trace.unwrap().path()).unwrap();
        assert_eq!(content.matches("goose-flow-v0").count(), 1);
        assert!(content.contains("\"rows_out\":1"));
    }
}

#[test]
fn session_and_fork_use_their_configured_sql_clock() {
    let fixed = goose_ir::GlobalContext::isolated()
        .unix_micros(3_600_123_456)
        .build();
    let ctx = SessionContext::new().with_global_context(fixed);
    for session in [&ctx, &ctx.fork()] {
        let rows = session
            .fixture_query("SELECT NOW() AS clock, CURRENT_TIMESTAMP AS instant")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(rows[0].columns.len(), 2);
        for column in &rows[0].columns {
            assert_eq!(
                column.get_scalar(0),
                goose_ir::ScalarValue::TimestampMicros(3_600_123_456)
            );
        }
    }
}

#[test]
fn mixed_integer_width_equijoins_match_all_signed_and_unsigned_domains() {
    let mut ctx = SessionContext::new();
    let l_schema = Schema::new(vec![
        Field::new("i8k", DataType::Int8, false),
        Field::new("i16k", DataType::Int16, false),
        Field::new("u8k", DataType::UInt8, false),
        Field::new("u16k", DataType::UInt16, false),
        Field::new("u32k", DataType::UInt32, false),
    ]);
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int8,
                &[-128, -1, 0, 42, 127].map(ScalarValue::Int8),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int16,
                &[-128, -1, 0, 42, 30000].map(ScalarValue::Int16),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::UInt8,
                &[0, 1, 42, 127, 255].map(ScalarValue::UInt8),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::UInt16,
                &[0, 42, 255, 30000, 65535].map(ScalarValue::UInt16),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::UInt32,
                &[0, 42, 65535, 100000, u32::MAX].map(ScalarValue::UInt32),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_schema = Schema::new(vec![
        Field::new("i64k", DataType::Int64, false),
        Field::new("i32k", DataType::Int32, false),
    ]);
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[-128, 0, 42, 255, 30000, 65535, 100000].map(ScalarValue::Int64),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[-128, 0, 42, 255, 30000, 65535, 100000].map(ScalarValue::Int32),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("narrow_l", l_schema, vec![l_batch]);
    ctx.register_memory("wide_r", r_schema, vec![r_batch]);

    for (sql, expected) in [
        (
            "SELECT COUNT(*) FROM narrow_l l JOIN wide_r r ON l.i8k = r.i64k",
            3i64,
        ),
        (
            "SELECT COUNT(*) FROM narrow_l l JOIN wide_r r ON l.i16k = r.i32k",
            4i64,
        ),
        (
            "SELECT COUNT(*) FROM narrow_l l JOIN wide_r r ON l.u8k = r.i64k",
            3i64,
        ),
        (
            "SELECT COUNT(*) FROM narrow_l l JOIN wide_r r ON l.u16k = r.i32k",
            5i64,
        ),
        (
            "SELECT COUNT(*) FROM narrow_l l JOIN wide_r r ON l.u32k = r.i64k",
            4i64,
        ),
    ] {
        let rows = ctx.fixture_query(sql).unwrap().collect().unwrap();
        assert_eq!(
            rows[0].column(0).get_scalar(0),
            ScalarValue::Int64(expected),
            "{sql}"
        );
    }
}

#[test]
fn explain_analyze_counts_output_rows_without_retaining_batches() {
    // Each batch produces 1,024 rows x 256-byte string = ~256 KiB; 16 batches = ~4 MiB total
    // output, well above the 2 MiB query memory limit. Retaining all batches would OOM, while
    // the zero-retention counting sink completes and reports the exact `output_rows`.
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let pad = "x".repeat(256);
    let mut batches = Vec::with_capacity(16);
    for b in 0..16i64 {
        let ids: Vec<_> = (0..1024i64)
            .map(|i| ScalarValue::Int64(b * 1024 + i))
            .collect();
        let strs: Vec<_> = (0..1024)
            .map(|i| ScalarValue::Utf8(format!("{b:02}-{i:04}-{pad}")))
            .collect();
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &strs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let config = goose_exec::ExecutionConfig {
        num_drivers: 1,
        batch_size: 1024,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..goose_exec::ExecutionConfig::default()
    };
    let mut ctx = SessionContext::with_config(config);
    ctx.register_memory("wide_stream", schema, batches);

    let SqlOutput::Explain(text) = ctx
        .fixture_output("EXPLAIN ANALYZE SELECT id, payload || '!' AS p FROM wide_stream")
        .unwrap()
    else {
        panic!("expected EXPLAIN ANALYZE output");
    };
    assert!(
        text.contains("Output rows: 16384"),
        "expected exact Output rows: 16384 without retaining batches:\n{text}"
    );
}
