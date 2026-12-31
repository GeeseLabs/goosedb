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

//! Differential tests for small inputs with large partitions, wide values or many files.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use goose_dataframe::Database;
use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::MemoryPool;
use goose_exec::ProfileOperatorKind;
use goose_exec::ShuffleMode;
use goose_exec::execute_physical_plan_stream;
use goose_io::DiskSpillRuntime;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Float64;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Null;
use goose_ir::ScalarValue::Utf8;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
use goose_session::SessionContext;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use tempfile::tempdir;

type Rows = Vec<Vec<ScalarValue>>;

fn config(drivers: usize) -> ExecutionConfig {
    ExecutionConfig {
        num_drivers: drivers,
        batch_size: 512,
        morsel_size: 1024,
        ..Default::default()
    }
}

fn query(ctx: &SessionContext, sql: &str) -> (Rows, ExecutionProfile) {
    let session = Database::from_context(ctx.fork())
        .session(Default::default())
        .unwrap();
    let (batches, profile) = session
        .query(sql, &[])
        .and_then(|q| q.collect_with_profile())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.compact();
        rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
    }
    (rows, profile)
}

fn unordered(mut rows: Rows) -> Rows {
    rows.sort_unstable();
    rows
}

fn assert_rows(actual: &Rows, expected: &Rows, sql: &str) {
    assert_eq!(actual.len(), expected.len(), "{sql}");
    for (i, (row, wanted)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(row, wanted, "{sql}, row {i}");
    }
}

fn batch(schema: &Schema, cols: impl IntoIterator<Item = Vec<ScalarValue>>) -> RowVector {
    let vectors = cols
        .into_iter()
        .enumerate()
        .map(|(i, values)| Vector::from_scalars(&schema.fields[i].data_type, &values).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn cluster(workers: usize, mode: ShuffleMode, dir: &Path) -> (Vec<WorkerNode>, SessionContext) {
    let cfg = ExecutionConfig {
        memory_limit_bytes: Some(16 << 20),
        aqe_enabled: false,
        broadcast_threshold_bytes: 0,
        shuffle_uri: (mode == ShuffleMode::ObjectStore)
            .then(|| dir.join("shuffle").display().to_string()),
        shuffle_mode: mode,
        pipeline_overlap_enabled: false,
        ..config(1)
    };
    let nodes: Vec<_> = (0..workers)
        .map(|i| {
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                cfg.clone(),
                goose_lakehouse::io_storage_provider_with_spill_dir(Some(
                    dir.join(format!("worker{i}")),
                )),
            )
            .unwrap()
        })
        .collect();
    let ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: nodes.iter().map(WorkerNode::addr).collect(),
        },
        ..cfg
    })
    .with_spill_dir(dir.join("coordinator"));
    (nodes, ctx)
}

#[test]
fn skew_and_null_bursts_spill_without_losing_rows_or_reservations() {
    let dir = tempdir().unwrap();
    let mut oracle = SessionContext::with_config(config(1));
    let mut tight = SessionContext::with_config(config(3).with_memory_limit_bytes(Some(4 << 20)));
    let pad = "z".repeat(256);
    for (name, rows) in [("fact", 30_000), ("dim", 24_000)] {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]);
        let mut batches = Vec::new();
        for start in (0..rows).step_by(512) {
            let range = start..rows.min(start + 512);
            let keys = range
                .clone()
                .map(|i| match (name, i % 1000) {
                    ("fact", 0..800) => Int64(7),
                    ("fact", 800..900) => Null(DataType::Int64),
                    _ => Int64(i),
                })
                .collect();
            batches.push(batch(
                &schema,
                vec![
                    keys,
                    range.clone().map(Int64).collect(),
                    range.map(|i| Utf8(format!("{pad}{i:05}"))).collect(),
                ],
            ));
        }
        oracle.register_memory(name, schema.clone(), batches.clone());
        tight.register_memory(name, schema, batches);
    }

    let mut queries = vec![
        "SELECT k, COUNT(*), SUM(v), MIN(s), MAX(s), COUNT(DISTINCT s) FROM fact GROUP BY k".to_owned(),
        "SELECT v, s FROM fact ORDER BY s DESC, v".to_owned(),
        "SELECT v, s, ROW_NUMBER() OVER w, SUM(v) OVER w FROM fact WINDOW w AS (PARTITION BY k ORDER BY v ROWS UNBOUNDED PRECEDING)".to_owned(),
    ];
    for join in ["INNER", "LEFT", "LEFT SEMI", "LEFT ANTI"] {
        let projection = if join.ends_with("SEMI") || join.ends_with("ANTI") {
            "f.v"
        } else {
            "f.v, d.v"
        };
        // The residual keeps the wide build payload live even for existence joins.
        queries.push(format!(
            "SELECT {projection} FROM fact f {join} JOIN dim d ON f.k=d.k AND f.s >= d.s"
        ));
    }
    let catalog = tight.effective_catalog();
    for sql in queries {
        let plan = tight
            .physical_query_plan(&tight.query_logical_plan(&sql).unwrap())
            .unwrap();
        let pool = MemoryPool::new(4 << 20);
        let disk = Arc::new(DiskSpillRuntime::new(dir.path()));
        let exec = ExecutionContext::local(tight.config(), &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(disk.clone());
        let mut actual = Vec::new();
        for b in execute_physical_plan_stream(&plan, &exec).unwrap() {
            let b = b.unwrap_or_else(|e| panic!("{sql}: {e:?}")).compact();
            actual.extend((0..b.num_rows).map(|r| b.get_row(r)));
        }
        assert!(disk.bytes_spilled() > 0, "no spill: {sql}");
        assert_eq!(pool.reserved_bytes(), 0, "{sql}");
        assert!(pool.peak_bytes() <= 4 << 20);
        assert_eq!(disk.live_bytes(), 0);
        drop(exec);
        drop(disk);
        assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
        let (expected, _) = query(&oracle, &sql);
        if sql.contains("ORDER BY s DESC") {
            assert_rows(&actual, &expected, &sql);
        } else {
            assert_rows(&unordered(actual), &unordered(expected), &sql);
        }
    }
}

#[test]
fn many_files_pruning_shuffle_and_partitioned_sink() {
    let dir = tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]);
    let data = batch(
        &schema,
        vec![
            (0..12_288).map(|i| Int64(i / 256)).collect(),
            (0..12_288).map(Int64).collect(),
        ],
    );
    let mut oracle = SessionContext::with_config(config(1));
    oracle.register_memory("src", schema.clone(), vec![data.clone()]);
    let mut parquet = Vec::new();
    let native = dir.path().join("native");
    for format in [IcebergDataFormat::Parquet, IcebergDataFormat::Goose] {
        let root = dir.path().join(if format == IcebergDataFormat::Goose {
            "native"
        } else {
            "parquet"
        });
        IcebergTableWriter::write_table_with_options(
            &root,
            &schema,
            std::slice::from_ref(&data),
            goose_lakehouse::iceberg::BatchTableWriteOptions {
                partition: Some(PartitionConfig {
                    source_col: "p".into(),
                    partition_field_name: "partition_p".into(),
                    transform: PartitionTransform::Identity,
                }),
                max_row_group_size: 256,
                positional_deletes: &[],
                format_version: 3,
                data_format: format,
            },
        )
        .unwrap();
        let source = IcebergTableSource::open("parts", &root, None).unwrap();
        assert_eq!(source.try_data_files().unwrap().len(), 48);
        let (_, stats) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                None,
                &[col("p").lt(lit(16_i64))],
                256,
            ))
            .unwrap();
        assert_eq!(stats.pruned_files, 32);
        if format == IcebergDataFormat::Parquet {
            parquet = fs::read_dir(root.join("data"))
                .unwrap()
                .map(|e| e.unwrap().path())
                .collect();
        }
    }

    let sql =
        "SELECT id % 31 AS g, COUNT(*), SUM(id) FROM src WHERE p < 16 GROUP BY id % 31 ORDER BY g";
    let expected = query(&oracle, sql).0;
    let scan = "SELECT p, id FROM src ORDER BY id";
    let all_rows = query(&oracle, scan).0;
    for w in [1, 3, 4] {
        for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let (_nodes, mut dist) = cluster(w, mode, dir.path());
            dist.register_parquet("pq", parquet.clone()).unwrap();
            dist.register_iceberg("ice", &native, None).unwrap();
            for table in ["pq", "ice"] {
                assert_rows(
                    &query(&dist, &scan.replace("src", table)).0,
                    &all_rows,
                    table,
                );
                assert_eq!(
                    query(&dist, &sql.replace("src", table)).0,
                    expected,
                    "{w} {mode:?} {table}"
                );
            }
            if w == 3 {
                let output = dir.path().join(format!("out-{mode:?}"));
                let select = "SELECT p % 3 AS bucket, id FROM ice";
                if mode == ShuffleMode::DirectTcp {
                    dist.execute_etl_sql(&format!(
                        "COPY ({select}) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (bucket))",
                        output.display()
                    ))
                    .unwrap();
                } else {
                    dist.execute_etl_sql(&format!(
                        "CREATE TABLE buckets LOCATION '{}' WITH (FORMAT = 'parquet', PARTITION_BY = 'bucket')
                         AS {select} WHERE id % 2 = 0", output.display()
                    )).unwrap();
                    dist.execute_etl_sql(&format!("INSERT INTO buckets {select} WHERE id % 2 = 1"))
                        .unwrap();
                }
                for b in 0..3 {
                    let read = format!(
                        "SELECT id FROM read_parquet('{}/bucket={b}/*.parquet') ORDER BY id",
                        output.display()
                    );
                    let reference = format!("SELECT id FROM src WHERE p % 3 = {b} ORDER BY id");
                    assert_rows(
                        &query(&oracle, &read).0,
                        &query(&oracle, &reference).0,
                        &read,
                    );
                }
                let read = format!(
                    "SELECT bucket, id FROM read_parquet('{}/**/*.parquet') ORDER BY id",
                    output.display()
                );
                assert_eq!(
                    query(&oracle, &read).0,
                    query(&oracle, "SELECT p % 3, id FROM src ORDER BY id").0
                );
            }
        }
    }
}

#[test]
fn cross_type_joins_and_filtered_distinct_on_three_workers() {
    let dir = tempdir().unwrap();
    let (_nodes, mut dist) = cluster(3, ShuffleMode::DirectTcp, dir.path());
    let mut oracle = SessionContext::with_config(config(1));
    let exact = 1_i64 << 53;
    let ints = [
        Int64(exact),
        Int64(exact + 1),
        Int64(i64::MAX),
        Int64(0),
        Int64(-9),
        Null(DataType::Int64),
    ];
    let floats = [
        Float64(exact as f64),
        Float64(i64::MAX as f64),
        Float64(-0.0),
        Float64(0.0),
        Float64(f64::NAN),
        Float64(f64::INFINITY),
        Float64(f64::NEG_INFINITY),
        Null(DataType::Float64),
    ];
    for (table, ty, keys, n) in [
        ("a", DataType::Int64, ints.as_slice(), 12_000),
        ("b", DataType::Float64, floats.as_slice(), floats.len()),
    ] {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", ty, true),
        ]);
        let batch = batch(
            &schema,
            vec![
                (0..n as i64).map(Int64).collect(),
                keys.iter().cloned().cycle().take(n).collect(),
            ],
        );
        let path = dir.path().join(format!("{table}.parquet"));
        goose_io::write_parquet_file(&path, &schema, std::slice::from_ref(&batch), 256).unwrap();
        dist.register_parquet(table, vec![path]).unwrap();
        oracle.register_memory(table, schema, vec![batch]);
    }
    for join in ["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"] {
        let projection = if join.starts_with("LEFT ") {
            "a.id"
        } else {
            "a.id, b.id"
        };
        let sql = format!("SELECT {projection} FROM a {join} JOIN b ON a.k=b.k");
        assert_eq!(
            unordered(query(&dist, &sql).0),
            unordered(query(&oracle, &sql).0),
            "{join}"
        );
    }
    let sql = "SELECT g, SUM(DISTINCT x) FILTER (WHERE p), COUNT(DISTINCT x) FILTER (WHERE p) FROM
        (SELECT id % 3 AS g, CASE WHEN k IS NULL THEN NULL ELSE id % 17 - 9 END AS x, id % 5 < 2 AS p FROM a) q GROUP BY g ORDER BY g";
    assert_eq!(query(&dist, sql).0, query(&oracle, sql).0);
}

#[test]
fn wide_projection_and_dictionary_fallback_preserve_predicates() {
    let dir = tempdir().unwrap();
    let mut oracle = SessionContext::with_config(config(1));
    let mut files = SessionContext::with_config(config(2).with_memory_limit_bytes(Some(8 << 20)))
        .with_spill_dir(dir.path().join("spill"));
    let schema = Schema::new(
        (0..120)
            .map(|c| Field::new(format!("c{c}"), DataType::Int64, false))
            .collect(),
    );
    let wide = batch(
        &schema,
        (0..120).map(|c| {
            (0..10_000)
                .map(|i| Int64((i * (c + 1) + c) % 127))
                .collect()
        }),
    );
    let path = dir.path().join("wide.parquet");
    goose_io::write_parquet_file(&path, &schema, std::slice::from_ref(&wide), 512).unwrap();
    files.register_parquet("wide", vec![path]).unwrap();
    oracle.register_memory("wide", schema, vec![wide]);
    let sql = "SELECT c3, SUM(c97) FROM wide WHERE c50 > 10 GROUP BY c3 ORDER BY c3";
    assert_eq!(query(&files, sql).0, query(&oracle, sql).0);

    let prefix = "a".repeat(80);
    let key = |i| format!("{prefix}_{i:04}");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let data = batch(
        &schema,
        vec![
            (0..10_000).map(Int64).collect(),
            (0..10_000)
                .map(|i| Utf8(key(if i < 4096 { i % 4 } else { i })))
                .collect(),
        ],
    );
    let path = dir.path().join("strings.parquet");
    goose_io::write_parquet_file(&path, &schema, std::slice::from_ref(&data), 1024).unwrap();
    files.register_parquet("pq", vec![path]).unwrap();
    oracle.register_memory("src", schema, vec![data]);
    let native = dir.path().join("strings.goose");
    oracle
        .execute_etl_sql(&format!(
            "COPY (SELECT * FROM src) TO '{}' WITH (FORMAT GOOSE, ROW_GROUP_ROWS 1024)",
            native.display()
        ))
        .unwrap();
    files.register_goose("native", native).unwrap();
    for predicate in [
        format!("s = '{}'", key(9999)),
        format!("s IN ('{}','{}')", key(1), key(9999)),
        format!("s BETWEEN '{}' AND '{}'", key(8999), key(9011)),
    ] {
        let sql = format!("SELECT id, s FROM src WHERE {predicate}");
        let expected = unordered(query(&oracle, &sql).0);
        for table in ["pq", "native"] {
            assert_eq!(
                unordered(query(&files, &sql.replace("src", table)).0),
                expected
            );
        }
    }
    fn filtered_scan(node: &ExecutionProfileNode) -> bool {
        (matches!(node.kind, ProfileOperatorKind::Scan { .. })
            && !node.rf_meta.applied_producer_join_ids.is_empty())
            || node.children.iter().any(filtered_scan)
    }
    let sql = "SELECT f.id, b.id FROM src f JOIN src b ON f.s=b.s WHERE b.id IN (1,9999)";
    let expected = unordered(query(&oracle, sql).0);
    for table in ["pq", "native"] {
        let (rows, profile) = query(&files, &sql.replace("src", table));
        assert!(
            profile.root.as_ref().is_some_and(filtered_scan),
            "{profile:?}"
        );
        assert_rows(&unordered(rows), &expected, sql);
    }
}

#[test]
fn bounded_window_and_high_group_string_extrema_scale_linearly() {
    let mut small = [Duration::ZERO; 2];
    for n in [4_000_i64, 40_000] {
        let mut ctx =
            SessionContext::with_config(config(1).with_memory_limit_bytes(Some(16 << 20)));
        let dir = tempdir().unwrap();
        ctx = ctx.with_spill_dir(dir.path());
        let schema = Schema::new(vec![
            Field::new("o", DataType::Int64, false),
            Field::new("x", DataType::Float64, false),
            Field::new("s", DataType::Utf8, false),
        ]);
        let tag = |i| Utf8(format!("high-cardinality-{i:05}"));
        let input = batch(
            &schema,
            vec![
                (0..n).map(Int64).collect(),
                (0..n).map(|i| Float64(i as f64)).collect(),
                (0..n).map(tag).collect(),
            ],
        );
        ctx.register_memory("t", schema, vec![input]);
        let groups = n / 2;
        let queries = [
            "SELECT o, AVG(x) OVER (PARTITION BY o % 4 ORDER BY o
             ROWS BETWEEN 32 PRECEDING AND CURRENT ROW) FROM t"
                .to_owned(),
            format!("SELECT o % {groups}, MIN(s), MAX(s) FROM t GROUP BY o % {groups}"),
        ];
        for (i, sql) in queries.iter().enumerate() {
            let plan = ctx
                .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
                .unwrap();
            let (batches, profile) = ctx.execute_physical(&plan).unwrap();
            let elapsed = Duration::from_nanos(profile.total_wall_ns);
            assert!(!elapsed.is_zero());
            if n == 4000 {
                small[i] = elapsed;
            } else {
                assert!(
                    elapsed <= 40 * small[i] + Duration::from_millis(500),
                    "{sql}: {:?} -> {elapsed:?}",
                    small[i]
                );
            }
            let mut seen = vec![false; if i == 0 { n } else { groups } as usize];
            for b in batches {
                let b = b.compact();
                for r in 0..b.num_rows {
                    let row = b.get_row(r);
                    let Int64(id) = row[0] else {
                        panic!("expected integer id")
                    };
                    assert!(!std::mem::replace(&mut seen[id as usize], true));
                    if i == 0 {
                        // Orders in one partition are four apart; average the two endpoints.
                        assert_eq!(row[1], Float64((id - 2 * (id / 4).min(32)) as f64));
                    } else {
                        assert_eq!(row[1..], [tag(id), tag(id + groups)]);
                    }
                }
            }
            assert!(seen.into_iter().all(|s| s));
        }
    }
}

// Publish the metadata an external Iceberg ALTER TABLE ADD COLUMN would produce.
// The SQL front end supports scans of evolved schemas but does not bind ALTER.
fn add_optional_column(table: &Path) {
    let dir = table.join("metadata");
    let (version, path) = find_latest_metadata_file_with_version(&dir).unwrap();
    let metadata = goose_ir::variant::parse_json(&fs::read_to_string(path).unwrap()).unwrap();
    let object = metadata.as_ref().as_object().unwrap();
    let old = object.get("schemas").unwrap().get_index(0).unwrap();
    let new_schema = r#"{"type":"struct","schema-id":1,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"extra","required":false,"type":"long"}]}"#;
    let mut saw_properties = false;
    let mut members: Vec<_> = object
        .iter()
        .map(|(key, v)| {
            let value = match key {
                "schemas" => format!("[{},{new_schema}]", old.to_json_string()),
                "current-schema-id" => "1".to_owned(),
                "last-column-id" => "2".to_owned(),
                "properties" => {
                    saw_properties = true;
                    r#"{"write.format.default":"goose"}"#.to_owned()
                }
                _ => v.to_json_string(),
            };
            format!("\"{key}\":{value}")
        })
        .collect();
    if !saw_properties {
        members.push(r#""properties":{"write.format.default":"goose"}"#.to_owned());
    }
    let version = version + 1;
    fs::write(
        dir.join(format!("v{version}.metadata.json")),
        format!("{{{}}}", members.join(",")),
    )
    .unwrap();
    fs::write(dir.join("version-hint.text"), version.to_string()).unwrap();
}

#[test]
fn mixed_iceberg_snapshot_applies_deletes_and_schema_evolution_on_workers() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("events");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let data = batch(&schema, vec![(0..6000).map(Int64).collect()]);
    let deletes = vec![0_u64, 2999, 5999];
    IcebergTableWriter::write_table_v3(&root, &schema, &[data], None, 512, &[(0, deletes.clone())])
        .unwrap();
    add_optional_column(&root);
    let mut oracle = SessionContext::with_config(config(1));
    oracle.register_iceberg("events", &root, None).unwrap();
    oracle
        .execute_etl_sql(
            "INSERT INTO events SELECT range AS id, -range AS extra FROM range(6000,12000)",
        )
        .unwrap();
    let source = IcebergTableSource::open("events", &root, None).unwrap();
    let formats: BTreeSet<_> = source
        .try_data_files()
        .unwrap()
        .into_iter()
        .map(|f| f.file_format)
        .collect();
    assert_eq!(
        formats,
        BTreeSet::from(["PARQUET".to_owned(), "GOOSE".to_owned()])
    );
    assert!(source.try_delete_file_count().unwrap() > 0);
    let (_nodes, mut dist) = cluster(3, ShuffleMode::DirectTcp, dir.path());
    oracle.register_iceberg("events", &root, None).unwrap();
    dist.register_iceberg("events", &root, None).unwrap();
    let sql = "SELECT id, extra FROM events ORDER BY id";
    let expected: Rows = (0..12000)
        .filter(|&i| !deletes.contains(&(i as u64)))
        .map(|i| {
            vec![
                Int64(i),
                if i < 6000 {
                    Null(DataType::Int64)
                } else {
                    Int64(-i)
                },
            ]
        })
        .collect();
    assert_eq!(query(&oracle, sql).0, expected);
    assert_eq!(query(&dist, sql).0, expected);
}
