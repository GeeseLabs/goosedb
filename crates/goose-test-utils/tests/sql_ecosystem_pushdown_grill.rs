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

//! Typed differential execution and physical EXPLAIN contracts for layered SQL.
use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;

use goose_distributed::verify_plan_layouts;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlanner;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::row_batch;

fn session(workers: usize) -> SessionContext {
    SessionContext::with_config(ExecutionConfig {
        num_drivers: workers,
        hash_partitions: 8,
        execution_mode: if workers == 1 {
            ExecutionMode::Local
        } else {
            ExecutionMode::DistributedInProcess {
                num_workers: workers,
            }
        },
        ..Default::default()
    })
}

fn dimensions() -> SessionContext {
    let mut ctx = session(1);
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE accounts AS SELECT * FROM (VALUES
            (1,10),(2,20),(3,10),(4,30),(5,40),(6,NULL),(NULL,20),(8,10)
        ) t(k,geo);
        CREATE TEMP TABLE places AS SELECT * FROM (VALUES
            (10,'apac','jp','tokyo'),(20,'eu','fr','paris'),(30,NULL,'us','sf')
        ) t(geo,region,country,city);
        CREATE TEMP TABLE changes AS SELECT * FROM (VALUES
            (1,1,-3),(2,1,-3),(3,2,0),(4,3,7),(5,4,NULL),(6,NULL,2),
            (7,7,9),(8,2,0),(9,NULL,NULL),(10,1,5),(11,1,-3)
        ) t(id,k,v);
        CREATE TEMP TABLE prior AS SELECT * FROM (VALUES
            (1,1,-3),(2,1,-3),(3,2,1),(4,2,0),(5,4,NULL),(6,NULL,2),(7,8,8)
        ) t(id,k,v);
        CREATE TEMP TABLE target_tbl AS SELECT * FROM (VALUES
            (1,TIMESTAMP '2026-01-14 23:59:59.999999'), (2,NULL)
        ) t(k,updated_at);
        CREATE TEMP TABLE channels AS SELECT * FROM (VALUES
            (1,'web'), (2,'mobile'), (3,'api')
        ) t(channel_id,channel);
        CREATE TEMP TABLE tiers AS SELECT * FROM (VALUES
            (1,'standard'), (2,'plus'), (3,'premium')
        ) t(tier_id,label);
    ",
    )
    .unwrap();
    ctx
}

fn distributed(local: &SessionContext) -> SessionContext {
    let mut ctx = session(4);
    for (name, source) in local.catalog() {
        ctx.register_table(name, source.clone());
    }
    ctx
}

fn analytics(ctx: &mut SessionContext) {
    use ScalarValue::*;
    let mut fields = vec![
        Field::new("version_id", DataType::Int64, false),
        Field::new("entity_id", DataType::Int64, true),
        Field::new("updated_at", DataType::TimestampMicros, false),
        Field::new("dt", DataType::Date32, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("channel", DataType::Utf8, false),
    ];
    fields.extend((0..32).map(|i| Field::new(format!("attr{i}"), DataType::Int64, false)));
    let schema = Schema::new(fields);
    let day = goose_ir::parse_date32("2026-01-15").unwrap();
    for (base, name) in [(0, "web"), (192, "mobile"), (384, "api")] {
        let columns = (0..schema.len())
            .map(|col| {
                (0..192_i64)
                    .map(|i| {
                        let date = day + (i / 24) as i32 - 4;
                        match col {
                            0 => Int64(i + base),
                            1 if i % 17 == 0 => Null(DataType::Int64),
                            1 => Int64(i % 7 + 1),
                            2 => TimestampMicros(i64::from(date) * 86_400_000_000),
                            3 => Date32(date),
                            4 if i % 13 == 0 => Null(DataType::Int64),
                            4 => Int64(i % 19 - 9),
                            5 => Utf8(["web", "mobile", "api"][i as usize % 3].into()),
                            _ => Int64(i + col as i64),
                        }
                    })
                    .collect()
            })
            .collect::<Vec<_>>();
        ctx.register_memory(name, schema.clone(), vec![row_batch(&schema, &columns)]);
    }
    ctx.execute_etl_sql(
        r#"
        CREATE TEMP TABLE docs AS SELECT id,parse_json(doc) AS payload,parse_json(items) AS items
        FROM (VALUES (1,'{"code":2,"state":"ok"}','[0,2,2]'),
                     (2,'{"code":1,"state":"ok"}','[]'),
                     (3,'{"code":3,"state":"ok"}','[-1,3,null]'),
                     (4,'{}','[1]')) t(id,doc,items)
    "#,
    )
    .unwrap();
}

fn lakehouse(ctx: &mut SessionContext, root: &Path) {
    use ScalarValue::*;
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("account", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("unused", DataType::Int64, false),
    ]);
    let hive = root.join("hive");
    std::fs::create_dir_all(hive.join("year=2025/month=4")).unwrap();
    let ice = root.join("ice");
    std::fs::create_dir(&ice).unwrap();
    let mut files = Vec::new();
    for (n, (year, month)) in [(2024, 12), (2025, 1), (2025, 2), (2025, 3)]
        .into_iter()
        .enumerate()
    {
        let part = hive.join(format!("year={year}/month={month}"));
        std::fs::create_dir_all(&part).unwrap();
        let file = part.join("events.parquet");
        let start = n as i64 * 48;
        let ids = start..start + 48;
        let batch = row_batch(
            &schema,
            &[
                ids.clone().map(Int64).collect(),
                ids.clone().map(|i| Int64(i / 4)).collect(),
                ids.clone().map(|i| Int64(i % 11 - 5)).collect(),
                ids.map(Int64).collect(),
            ],
        );
        write_parquet_file(&file, &schema, &[batch], 12).unwrap();
        let relative_name = format!("part{n}.parquet");
        let staged_path = root.join(&relative_name);
        let bytes_written = std::fs::copy(&file, &staged_path).unwrap();
        let staged = IcebergStagedFile {
            staged_path,
            relative_name,
            bytes_written,
            rows_written: 48,
            partition_values: Default::default(),
            remote_uri: None,
            precomputed_stats: None,
        };
        // One commit per range keeps independent manifests in the current snapshot.
        let mode = if n == 0 {
            IcebergCommitMode::Overwrite
        } else {
            IcebergCommitMode::Append
        };
        IcebergTableWriter::commit_parquet_files(&ice, &schema, &[], &[staged], mode, 2).unwrap();
        let flat = root.join(format!("events{n}.parquet"));
        std::fs::copy(file, &flat).unwrap();
        files.push(flat);
    }
    ctx.register_parquet("events", files).unwrap();
    ctx.register_parquet_dir("history", hive).unwrap();
    ctx.register_iceberg("ledger", ice, None).unwrap();
}

type Rows = Vec<Vec<ScalarValue>>;

fn compare(
    local: &SessionContext,
    parallel: Option<&SessionContext>,
    id: &str,
    sql: &str,
    ordered: bool,
    mut snapshot: Option<&mut String>,
) -> Rows {
    let case = format!("{id}\n{sql}");
    let normalize = |mut rows: Rows| {
        if !ordered {
            rows.sort();
        }
        rows
    };
    let bound = local.query_logical_plan(sql).expect(&case);
    let raw = Optimizer::with_rules(vec![], 0)
        .optimize((*bound).clone())
        .expect(&case);
    let expected = normalize(eval_oracle(&raw, local).expect(&case));

    // The physical engine requires subquery lowering. All other cases also
    // exercise the unoptimized physical operators against the interpreter.
    if !raw.any_expr(&mut Expr::contains_subquery) {
        let plan = PhysicalPlanner::new(local.config(), local.catalog())
            .plan(&raw)
            .expect(&case);
        let (batches, _) = local
            .execute_physical(goose_session::context::StatementPlan::standalone(&plan))
            .expect(&case);
        let rows = concat_batches_to_rows(Arc::new(raw.schema()), &batches).expect(&case);
        assert_eq!(
            normalize(rows),
            expected,
            "unoptimized {case}\n{}",
            plan.display_tree()
        );
    }
    for (workers, ctx) in [(1, Some(local)), (4, parallel)] {
        let Some(ctx) = ctx else { continue };
        let lane = format!("w={workers} {case}");
        let plan = ctx
            .physical_query_plan(goose_session::context::StatementPlan::standalone(&raw))
            .expect(&lane);
        if workers > 1 {
            verify_plan_layouts(&plan, workers, ctx.catalog()).expect(&lane);
        }
        let (batches, profile) = ctx
            .execute_physical(&plan)
            .unwrap_or_else(|e| panic!("{lane}\n{}\n{e:?}", plan.display_tree()));
        let rows = concat_batches_to_rows(Arc::new(plan.schema()), &batches).expect(&lane);
        assert_eq!(normalize(rows), expected, "{lane}\n{}", plan.display_tree());
        if let Some(out) = snapshot.as_mut() {
            assert!(!expected.is_empty(), "{lane}");
            record_plan(out, id, workers, &plan.display_tree(), &profile);
        }
    }
    expected
}

fn check_fixture_rows(id: &str, rows: &Rows) {
    use ScalarValue::*;
    let expected = match id {
        "expanded" => vec![
            vec![Int64(1), Int64(2)],
            vec![Int64(1), Int64(2)],
            vec![Int64(3), Int64(3)],
        ],
        "asof_boundary" => vec![
            vec![Int64(2), Int64(-3)],
            vec![Int64(3), Int64(1)],
            vec![Int64(10), Int64(-3)],
            vec![Int64(11), Int64(-3)],
        ],
        "pivot" => vec![
            vec![Int64(1), Int64(9), Int64(-9)],
            vec![Int64(2), Int64(0), Int64(-17)],
            vec![Int64(3), Int64(-3), Int64(2)],
        ],
        "unpivot" => [
            (1, 1, Some(-3)),
            (2, 1, Some(-3)),
            (3, 2, Some(0)),
            (4, 3, Some(7)),
            (5, 4, None),
        ]
        .into_iter()
        .flat_map(|(i, k, v)| {
            [
                vec![Int64(i), Utf8("k".into()), Int64(k)],
                vec![
                    Int64(i),
                    Utf8("v".into()),
                    v.map_or(Null(DataType::Int64), Int64),
                ],
            ]
        })
        .collect(),
        "empty_membership" => [1, 6, 9]
            .into_iter()
            .map(|i| vec![Int64(i), Boolean(false), Boolean(true)])
            .collect(),
        "shared_partitions" => (96..144)
            .flat_map(|i| [vec![Int64(i)], vec![Int64(i)]])
            .collect(),
        _ => return,
    };
    assert_eq!(rows, &expected, "{id}");
}

fn record_plan(out: &mut String, id: &str, workers: usize, tree: &str, profile: &ExecutionProfile) {
    writeln!(out, "=== {id} w={workers} ===").unwrap();
    // Registered names hide paths, and display_tree numbers shared CTEs
    // by traversal. Elide expressions that can embed global column IDs.
    for line in tree.lines() {
        let summary = match line.split_once(':') {
            Some((op, _))
                if matches!(
                    op.split_whitespace().next_back(),
                    Some("ProjectExec" | "FilterExec")
                ) =>
            {
                op
            }
            _ => line,
        };
        writeln!(out, "{summary}").unwrap();
    }
    out.push('\n');
    // Four files of four row groups each. The partition query scans twice.
    let files = profile.aggregate_pruned_files();
    let groups = profile.aggregate_pruned_row_groups();
    match id {
        "row_groups" => assert_eq!((files, groups), (3, 13), "{id} w={workers}"),
        "shared_partitions" => assert_eq!(files, 3, "{id} w={workers}"),
        "partitions" => assert_eq!(files, 6, "{id} w={workers}"),
        "manifests" => assert_eq!((files, groups), (3, 1), "{id} w={workers}"),
        "shared_accounts" => {
            assert!(tree.contains("FilterExec: (entity_id = 1)"), "{tree}");
            assert!(tree.contains("FilterExec: (entity_id = 3)"), "{tree}");
        }
        "metric_buckets" => {
            assert!(tree.contains("FilterExec: (SUM(value) > 0)"), "{tree}")
        }
        "expanded" => assert!(tree.contains("FilterExec: (item > 0)"), "{tree}"),
        "snowflake" | "star" => assert!(!tree.contains("Cross"), "{tree}"),
        _ => {}
    }
}

const ANALYTICS_DAG: &[(&str, &str)] = &[
    ("layered_mart", "WITH
        raw AS (SELECT * FROM web),
        stg AS (SELECT version_id AS id, entity_id AS k, amount, dt, attr1 FROM raw),
        cleaned AS (SELECT id,k,COALESCE(amount,0) AS net,dt,attr1 FROM stg),
        enriched AS (SELECT *,COALESCE(attr1,net) AS gross FROM cleaned),
        intermediate AS (SELECT id AS sale,k,net,gross,dt AS sold FROM enriched),
        measures AS (SELECT sale,k,net,net*2 AS weighted,sold FROM intermediate),
        daily AS (SELECT sale,k AS account,weighted,sold FROM measures),
        mart AS (SELECT sale,account,weighted AS metric,sold FROM daily)
        SELECT sale,metric FROM mart WHERE account=3 AND sold>=DATE '2026-01-15' ORDER BY sale"),
    ("shared_accounts", "WITH shared AS MATERIALIZED (
        SELECT version_id, entity_id, amount, attr0 FROM web)
        SELECT version_id,amount FROM shared WHERE entity_id=1
        UNION ALL SELECT version_id,0 FROM shared WHERE entity_id=3 ORDER BY version_id"),
    ("latest_version", "WITH latest AS (
        SELECT * FROM web QUALIFY ROW_NUMBER() OVER (
            PARTITION BY entity_id ORDER BY updated_at DESC,version_id DESC)=1)
        SELECT entity_id,version_id,amount FROM latest WHERE entity_id IN (1,3,5,7)
        ORDER BY entity_id LIMIT 3"),
    ("wide_projection", "WITH raw AS (SELECT * EXCLUDE (attr0,attr1) FROM web),
        adjusted AS (SELECT * REPLACE (COALESCE(amount,0) AS amount) FROM raw)
        SELECT version_id,amount FROM adjusted WHERE version_id<10 ORDER BY version_id"),
    ("discriminator", "WITH all_events AS (
        SELECT version_id,dt,'web' AS src FROM web UNION ALL
        SELECT version_id,dt,'mobile' AS src FROM mobile UNION ALL
        SELECT version_id,dt,'api' AS src FROM api)
        SELECT version_id FROM all_events WHERE src='web' AND dt>=DATE '2026-01-15'
        ORDER BY version_id"),
    ("reject_padding", "SELECT c.id,p.city FROM changes c LEFT JOIN accounts a ON c.k=a.k
        LEFT JOIN places p ON a.geo=p.geo WHERE p.region='apac' ORDER BY c.id"),
    ("keep_padding", "SELECT c.id,p.city FROM changes c LEFT JOIN accounts a ON c.k=a.k
        LEFT JOIN places p ON a.geo=p.geo WHERE p.region IS NULL ORDER BY c.id"),
    ("default_region", "SELECT c.id,p.city FROM changes c LEFT JOIN accounts a ON c.k=a.k
        LEFT JOIN places p ON a.geo=p.geo WHERE COALESCE(p.region,'unknown')='unknown' ORDER BY c.id"),
    ("watermark", "SELECT version_id FROM web WHERE updated_at >
        (SELECT MAX(updated_at) FROM target_tbl) ORDER BY version_id"),
    ("latest_snapshot", "SELECT w.version_id FROM web w WHERE w.updated_at =
        (SELECT MAX(b.updated_at) FROM web b WHERE b.entity_id=w.entity_id) ORDER BY w.version_id"),
];

const SEMANTIC_LAYER: &[(&str, &str)] = &[
    (
        "metric_buckets",
        "SELECT bucket,metric FROM (
        SELECT bucket,SUM(value) AS metric FROM (
            SELECT channel,CASE WHEN value<0 THEN 'refund' ELSE 'sale' END AS bucket,
                   value,ds,stamp FROM (
                SELECT channel,COALESCE(amount,0) AS value, CAST(updated_at AS DATE) AS ds,
                       DATE_TRUNC('day',updated_at) AS stamp FROM web
            ) extracted
        ) classified WHERE ds>=DATE '2026-01-15' AND stamp<TIMESTAMP '2026-01-18 00:00:00'
        GROUP BY channel,bucket HAVING channel='web' AND SUM(value)>0
        ) metrics ORDER BY bucket",
    ),
    (
        "rollup",
        "SELECT * FROM (SELECT region,country,city,COUNT(*) AS n FROM places
        GROUP BY ROLLUP(region,country,city)) r WHERE city IS NULL ORDER BY region,country,n",
    ),
    (
        "cube",
        "SELECT * FROM (SELECT region,channel,COUNT(*) AS n FROM places CROSS JOIN channels
        GROUP BY CUBE(region,channel)) r WHERE region IS NULL ORDER BY channel,n",
    ),
    (
        "grouping_sets",
        "SELECT * FROM (SELECT region,country,city,COUNT(*) AS n FROM places
        GROUP BY GROUPING SETS ((region,country,city),(region,country),(region))) r
        WHERE region='apac' AND city IS NULL ORDER BY country,n",
    ),
    (
        "union_page",
        "SELECT id,metric FROM (SELECT version_id AS id,amount AS metric FROM web
        UNION ALL SELECT version_id,amount FROM mobile) u
        ORDER BY metric DESC,id ASC LIMIT 25 OFFSET 50",
    ),
    (
        "joined_page",
        "SELECT id,metric,geo FROM (SELECT w.version_id AS id,
        w.amount AS metric,a.geo FROM web w JOIN accounts a ON w.entity_id=a.k) m
        ORDER BY metric DESC,id ASC LIMIT 25 OFFSET 50",
    ),
    (
        "distinct_page",
        "SELECT * FROM (SELECT DISTINCT entity_id,amount FROM web) d
        WHERE entity_id IN (1,4) ORDER BY amount DESC,entity_id LIMIT 5",
    ),
    (
        "first_in_group",
        "SELECT * FROM (SELECT entity_id,version_id FROM web
        QUALIFY ROW_NUMBER() OVER (PARTITION BY entity_id ORDER BY version_id)=1) d
        WHERE entity_id>2 ORDER BY version_id LIMIT 3",
    ),
];

const ETL_CDC: &[(&str, &str)] = &[
    ("exists", "WITH base AS (SELECT c.id,c.k,a.geo FROM changes c LEFT JOIN accounts a ON c.k=a.k)
        SELECT id,geo FROM base b WHERE EXISTS (SELECT 1 FROM prior p WHERE b.k=p.k AND p.v<1)
        ORDER BY id"),
    ("not_exists", "WITH base AS (SELECT c.id,c.k,a.geo FROM changes c LEFT JOIN accounts a ON c.k=a.k)
        SELECT id,geo FROM base b WHERE NOT EXISTS (SELECT 1 FROM prior p WHERE b.k=p.k)
        ORDER BY id"),
    ("membership", "WITH base AS (SELECT c.id,c.k,a.geo FROM changes c LEFT JOIN accounts a ON c.k=a.k)
        SELECT id,geo,k IN (SELECT k FROM prior) AS seen,k NOT IN (SELECT k FROM prior) AS missing
        FROM base ORDER BY id"),
    ("empty_membership", "SELECT id,k IN (SELECT k FROM prior WHERE id<0) AS seen,
        k NOT IN (SELECT k FROM prior WHERE id<0) AS missing
        FROM changes WHERE id=1 OR k IS NULL ORDER BY id"),
    ("correlated_membership", "WITH base AS (SELECT c.id,c.k,a.geo FROM changes c LEFT JOIN accounts a ON c.k=a.k)
        SELECT id,geo,k IN (SELECT k FROM prior p WHERE p.id%2=b.id%2) AS seen,
            k NOT IN (SELECT k FROM prior p WHERE p.id%2=b.id%2) AS missing
        FROM base b ORDER BY id"),
    ("scalar_metric", "WITH base AS (SELECT c.id,c.k,a.geo FROM changes c LEFT JOIN accounts a ON c.k=a.k)
        SELECT id,geo,(SELECT MAX(v) FROM prior p WHERE p.k=b.k) AS latest FROM base b ORDER BY id"),
    ("nested_fields", "SELECT id,CAST(payload['code'] AS BIGINT) AS code FROM docs
        WHERE CAST(JSON_EXTRACT(payload,'$.state') AS VARCHAR)='ok' AND CAST(payload['code'] AS BIGINT)>1 ORDER BY id"),
    ("expanded", "SELECT * FROM (SELECT id,CAST(UNNEST(items) AS BIGINT) AS item FROM docs) d
        WHERE id<4 AND item>0 ORDER BY id,item"),
    ("asof_boundary", "SELECT id,price FROM (SELECT c.id,p.id AS stamp,p.v AS price FROM changes c
        LEFT ASOF JOIN prior p ON c.k=p.k AND c.id>=p.id) q
        WHERE id>=2 AND stamp<4 AND price<=1 ORDER BY id"),
    ("pivot", "SELECT * FROM (SELECT * FROM (SELECT entity_id,channel,amount FROM web) w
        PIVOT(SUM(amount) FOR channel IN ('web','mobile'))) p
        WHERE entity_id<4 ORDER BY entity_id"),
    ("unpivot", "SELECT * FROM (SELECT * FROM changes UNPIVOT INCLUDE NULLS
        (metric FOR field IN (k,v))) p WHERE id<=5 ORDER BY id,field"),
    ("filtered_totals", "SELECT * FROM (SELECT entity_id,SUM(amount) FILTER (WHERE amount>0) AS credits,
        COUNT(*) FILTER (WHERE amount IS NULL) AS missing FROM web GROUP BY entity_id) t
        WHERE entity_id<4 ORDER BY entity_id"),
];

const LAKEHOUSE: &[(&str, &str)] = &[
    ("row_groups", "WITH raw AS (SELECT * FROM events),
        stg AS (SELECT id,account AS k,amount,unused FROM raw),
        details AS (SELECT s.*,a.geo FROM stg s LEFT JOIN accounts a ON s.k=a.k),
        mart AS (SELECT * FROM details QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC)=1)
        SELECT id,k,geo FROM mart WHERE k BETWEEN 4 AND 9 ORDER BY k LIMIT 4"),
    ("partitions", "WITH slices AS (SELECT id,year,month FROM history WHERE amount>=0
        UNION ALL SELECT id,year,month FROM history WHERE amount<0)
        SELECT id FROM slices WHERE year=2025 AND month=2 ORDER BY id"),
    ("shared_partitions", "WITH p AS MATERIALIZED (
        SELECT id FROM history WHERE year = 2025 AND month = 2
    )
    SELECT id FROM p
    UNION ALL
    SELECT id FROM p
    ORDER BY id"),
    ("manifests", "WITH raw AS (SELECT id,account,amount FROM ledger),
        metrics AS (SELECT id,account,amount*2 AS score FROM raw),
        totals AS (SELECT account,SUM(score) AS metric FROM metrics
                   WHERE id BETWEEN 96 AND 131 AND ABS(score)>2 GROUP BY account)
        SELECT account,metric FROM totals ORDER BY metric DESC,account LIMIT 5"),
];

const HYBRID: &[(&str, &str)] = &[
    (
        "snowflake",
        "SELECT SUBSTRING(p.region,1,2) AS area,EXTRACT(YEAR FROM w.dt) AS yr,
        t.label,SUM(w.amount) AS total
        FROM web w,accounts a,places p,channels c,tiers t
        WHERE w.entity_id=a.k AND a.geo=p.geo AND w.channel=c.channel
          AND (a.k+c.channel_id)%3+1=t.tier_id
          AND EXISTS (SELECT 1 FROM prior r WHERE r.k=w.entity_id)
          AND NOT EXISTS (SELECT 1 FROM changes x WHERE x.k=a.k AND x.v>6)
        GROUP BY SUBSTRING(p.region,1,2),EXTRACT(YEAR FROM w.dt),t.label
        HAVING COUNT(*)>1 ORDER BY total DESC,area,yr,t.label LIMIT 5",
    ),
    (
        "star",
        "SELECT c.channel,t.label,p.country,COUNT(*) AS n
        FROM web w,channels c,tiers t,accounts a,places p,prior r
        WHERE w.channel=c.channel AND w.entity_id=a.k AND a.geo=p.geo
          AND r.k=a.k AND (w.version_id%3)+1=t.tier_id
          AND p.region IS NOT NULL AND w.dt>=DATE '2026-01-15'
        GROUP BY c.channel,t.label,p.country HAVING COUNT(*)>1
        ORDER BY n DESC,c.channel,t.label,p.country LIMIT 6",
    ),
];

#[test]
fn distinct_on_matches_explicit_window() {
    let sql = "SELECT * FROM (SELECT DISTINCT ON (k) k,id FROM changes ORDER BY k,id) d
             WHERE k>2 ORDER BY id LIMIT 3";
    let window_sql = "SELECT k, id FROM (
             SELECT k, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY k, id) AS rn FROM changes
         ) d WHERE rn = 1 AND k > 2 ORDER BY id LIMIT 3";
    let ctx = dimensions();
    let parallel = distributed(&ctx);
    let distinct_rows = compare(&ctx, Some(&parallel), "distinct_on", sql, true, None);
    let window_rows = compare(
        &ctx,
        Some(&parallel),
        "window_equiv",
        window_sql,
        true,
        None,
    );
    assert_eq!(distinct_rows, window_rows);

    let bad_sql = "SELECT DISTINCT ON (k) k, id FROM changes ORDER BY id, k";
    for session in [&ctx, &parallel] {
        let error = session.query_logical_plan(bad_sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{error}");
    }
}

#[test]
fn ecosystem_plans() {
    let mut local = dimensions();
    analytics(&mut local);
    let root = tempfile::tempdir().unwrap();
    lakehouse(&mut local, root.path());
    let parallel = distributed(&local);
    let mut plans = String::from(
        "---\nsource: crates/goose-test-utils/tests/sql_ecosystem_pushdown_grill.rs\n---\n",
    );
    for &(id, sql) in [ANALYTICS_DAG, SEMANTIC_LAYER, ETL_CDC, LAKEHOUSE, HYBRID]
        .into_iter()
        .flatten()
    {
        let rows = compare(&local, Some(&parallel), id, sql, true, Some(&mut plans));
        check_fixture_rows(id, &rows);
    }
    for (op, null_value) in [
        ("EXCEPT", None),
        ("EXCEPT ALL", None),
        ("INTERSECT", Some(2)),
        ("INTERSECT ALL", Some(2)),
    ] {
        let source = format!(
            "FROM (SELECT k,v FROM changes {op} SELECT k,v FROM prior) d
            WHERE k IS NULL OR k<=4"
        );
        compare(
            &local,
            Some(&parallel),
            op,
            &format!("SELECT k {source}"),
            false,
            Some(&mut plans),
        );
        let sql = format!("SELECT k,v {source}");
        let rows = compare(
            &local,
            Some(&parallel),
            &format!("{op} tuples"),
            &sql,
            false,
            Some(&mut plans),
        );
        let null_keys: Rows = rows.into_iter().filter(|row| row[0].is_null()).collect();
        let null = ScalarValue::Null(DataType::Int64);
        assert_eq!(
            null_keys,
            [vec![
                null.clone(),
                null_value.map_or(null, ScalarValue::Int64)
            ]],
            "{sql}"
        );
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/optimizer/ecosystem/ecosystem_plans.snap");
    let plans = plans.trim_end().to_owned() + "\n";
    if GlobalContext::current()
        .env_var("UPDATE_SNAPSHOTS")
        .as_deref()
        == Some("1")
    {
        std::fs::write(&path, &plans).unwrap();
    }
    let expected = std::fs::read_to_string(path).unwrap().replace("\r\n", "\n");
    let mut sections = expected.split("\n\n");
    for actual in plans.split("\n\n") {
        let golden = sections.next().unwrap_or_default();
        assert!(golden == actual, "expected\n{golden}\nactual\n{actual}");
    }
    assert_eq!(sections.next(), None);
}

// Cross join kind, input construction and final operator independently. A
// separate stream per case makes a failure reproducible without its prefix.
fn generated(i: usize) -> String {
    let mut rng = SplitMixRng::new(0x51ec_7055 ^ i as u64);
    let pred = [
        "v IS NULL OR k>=2",
        "NOT (v<0 OR k=4)",
        "k IN (1,3,7,NULL)",
        "v IS NOT NULL AND COALESCE(k,0)<7",
        "CASE WHEN k IS NULL THEN v>0 ELSE k<>2 END",
        "NOT (k=1 AND v IS NULL)",
    ][rng.gen_range(0, 6) as usize];
    let join = ["INNER", "LEFT", "RIGHT", "FULL", "CROSS"][i % 5];
    let on = if join == "CROSS" {
        ""
    } else if rng.gen_range(0, 2) == 0 {
        " ON a.k=b.k"
    } else {
        " ON a.k=b.k AND a.id>=b.id"
    };
    let cutoff = rng.gen_range(2, 9);
    let source = match (i / 5) % 4 {
        0 => format!("SELECT * FROM changes WHERE {pred}"),
        1 => format!(
            "SELECT * FROM changes WHERE {pred} UNION ALL SELECT * FROM prior WHERE id<{cutoff}"
        ),
        2 => format!("SELECT * FROM changes EXCEPT SELECT * FROM prior WHERE {pred}"),
        _ => format!("SELECT * FROM changes INTERSECT SELECT * FROM prior WHERE {pred}"),
    };
    let shared = rng.gen_range(0, 2) == 1;
    let right = if shared { "src" } else { "prior" };
    let hint = if shared { "MATERIALIZED" } else { "" };
    let mut sql = format!(
        "WITH src AS {hint} ({source}),
        pairs AS (SELECT a.id AS x,b.id AS y,COALESCE(a.k,b.k) AS k,
            CASE WHEN a.v IS NULL THEN b.v ELSE a.v END AS v
            FROM src a {join} JOIN {right} b{on})"
    );
    let depth = rng.gen_range(2, 5);
    let mut input = "pairs";
    if depth >= 3 {
        sql = format!("{sql}, selected AS (SELECT * FROM pairs WHERE x IS NULL OR x<>{cutoff})");
        input = "selected";
    }
    if depth == 4 {
        sql.push_str(", scored AS (SELECT x,y,k,COALESCE(v,0) AS v FROM selected)");
        input = "scored";
    }
    let threshold = rng.gen_range(1, 4);
    let body = match i / 20 {
        0 | 1 => {
            let negation = if i < 20 { "" } else { "NOT" };
            format!(
                "SELECT x,y,k,v FROM {input} p WHERE {negation} EXISTS
                (SELECT 1 FROM prior t WHERE t.k=p.k AND t.id<={cutoff}) ORDER BY k,x,y,v"
            )
        }
        2 | 3 => {
            let keys = if i < 60 { "k" } else { "ROLLUP(k)" };
            format!(
                "SELECT k,SUM(v) FILTER (WHERE v<{cutoff}) AS total,COUNT(*) AS n
                FROM {input} GROUP BY {keys} HAVING COUNT(*)>={threshold} ORDER BY total,k,n"
            )
        }
        4..=6 => {
            let window = match i / 20 {
                4 => "ROW_NUMBER() OVER (PARTITION BY k ORDER BY x,y,v)",
                5 => "RANK() OVER (PARTITION BY k ORDER BY v DESC)",
                _ => "SUM(v) OVER (PARTITION BY k ORDER BY x,y,v ROWS UNBOUNDED PRECEDING)",
            };
            format!(
                "SELECT x,y,k,v,{window} AS position_in_group FROM {input}
                QUALIFY position_in_group<={threshold} ORDER BY position_in_group,k,x,y,v"
            )
        }
        _ => format!("SELECT DISTINCT k,v FROM {input} WHERE {pred} ORDER BY v DESC,k"),
    };
    let limit = rng.gen_range(2, 10);
    let offset = rng.gen_range(0, 3);
    format!("{sql} {body} LIMIT {limit} OFFSET {offset}")
}

#[test]
fn seeded_layers() {
    let local = dimensions();
    let parallel = distributed(&local);
    let mut queries = BTreeSet::new();
    for i in 0..160 {
        let sql = generated(i);
        assert!(queries.insert(sql.clone()), "duplicate case {i}\n{sql}");
        // Rotate the distributed lane so each block of five exercises a
        // different join kind while keeping every input and final operator.
        let distributed = (i % 5 == (i / 5) % 5).then_some(&parallel);
        compare(&local, distributed, &format!("case {i}"), &sql, true, None);
    }
}
