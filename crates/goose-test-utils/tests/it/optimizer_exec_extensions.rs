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

//! End-to-end SQL differential parity and physical plan verification for Wave 3 Package B2:
//! - Prefix-compatible multi-window reordering/merging & upstream physical ordering reuse
//! - Cost-driven multi-hop / filtered-dim / LEFT JOIN / M:N dual-side split pre-aggregation
//! - Hypergraph non-inner join reordering (`Inner`/`Left`/`Right`/`LeftSemi`/`LeftAnti`)

use std::collections::HashMap;
use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_exec::planner::PhysicalPlanner;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::stats::ColumnStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_vector::FlatVector;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::Vector;

fn collect_rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| {
                    dense
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn collect_with_config(config: &ExecutionConfig, sql: &str) -> Vec<Vec<ScalarValue>> {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    collect_rows(&db, sql)
}

fn explain_physical(config: &ExecutionConfig, sql: &str) -> String {
    let ctx = SessionContext::with_config(config.clone());
    let logical = (*ctx.query_logical_plan(sql).unwrap()).clone();
    let optimized = Optimizer::new().optimize(logical).unwrap();
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(config, &catalog);
    planner
        .plan_for_workers(&optimized, 1)
        .unwrap()
        .display_tree()
}

#[test]
fn multi_window_prefix_merge_and_upstream_order_reuse_sql_parity() {
    let cfg = ExecutionConfig::default();

    // 1. Multi-window query with order-free partition agg + prefix chain `(a; b)` + `(a; b, c)`
    //    + ties + NULLs + opposite sort direction.
    let sql = "
        WITH t AS (
            SELECT * FROM (VALUES
                (1, 10, 1, 100),
                (1, 10, 2, 200),
                (1, 20, 1, 50),
                (1, NULL, 3, 75),
                (2, 5, 2, 300),
                (2, 5, 1, 400),
                (2, 15, 1, NULL),
                (NULL, 1, 1, 10),
                (NULL, 1, 2, 20)
            ) v(a, b, c, val)
        )
        SELECT
            a, b, c,
            SUM(val) OVER (PARTITION BY a) AS s_part,
            SUM(val) OVER (PARTITION BY a ORDER BY b NULLS FIRST) AS s_ab,
            ROW_NUMBER() OVER (PARTITION BY a ORDER BY b NULLS FIRST, c ASC) AS rn_abc,
            RANK() OVER (PARTITION BY a ORDER BY b NULLS FIRST) AS rk_ab,
            SUM(val) OVER (PARTITION BY a ORDER BY b DESC NULLS LAST) AS s_ab_desc
        FROM t
        ORDER BY a NULLS LAST, b NULLS FIRST, c ASC
    ";

    // Reference query computes each window independently via separate CTEs (no merging).
    let oracle_sql = "
        WITH t AS (
            SELECT * FROM (VALUES
                (1, 10, 1, 100),
                (1, 10, 2, 200),
                (1, 20, 1, 50),
                (1, NULL, 3, 75),
                (2, 5, 2, 300),
                (2, 5, 1, 400),
                (2, 15, 1, NULL),
                (NULL, 1, 1, 10),
                (NULL, 1, 2, 20)
            ) v(a, b, c, val)
        ),
        w1 AS (SELECT *, SUM(val) OVER (PARTITION BY a) AS s_part FROM t),
        w2 AS (SELECT *, SUM(val) OVER (PARTITION BY a ORDER BY b NULLS FIRST) AS s_ab FROM w1),
        w3 AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b NULLS FIRST, c ASC) AS rn_abc FROM w2),
        w4 AS (SELECT *, RANK() OVER (PARTITION BY a ORDER BY b NULLS FIRST) AS rk_ab FROM w3),
        w5 AS (SELECT *, SUM(val) OVER (PARTITION BY a ORDER BY b DESC NULLS LAST) AS s_ab_desc FROM w4)
        SELECT a, b, c, s_part, s_ab, rn_abc, rk_ab, s_ab_desc
        FROM w5
        ORDER BY a NULLS LAST, b NULLS FIRST, c ASC
    ";

    let actual = collect_with_config(&cfg, sql);
    let expected = collect_with_config(&cfg, oracle_sql);
    assert_eq!(
        actual, expected,
        "multi-window prefix merge/reorder must match oracle"
    );

    // Verify physical plan reduces stage count (s_part folded into (a; b, c), and s_ab + rk_ab
    // share one stage).
    let plan = explain_physical(&cfg, sql);
    let win_count = plan.matches("Window").count();
    assert!(
        win_count <= 3,
        "expected <= 3 Window stages after merging order-free agg and identical stages, got {win_count}:\n{plan}"
    );

    // 2. Unpartitioned ordered window followed by identical ORDER BY elides top SortExec.
    let ordered_sql = "
        WITH t AS (
            SELECT value AS a, (value * 7) % 13 AS b
            FROM generate_series(1, 50) s(value)
        )
        SELECT
            a, b,
            SUM(a) OVER () AS total_a,
            ROW_NUMBER() OVER (ORDER BY b ASC NULLS LAST, a ASC NULLS LAST) AS rn,
            SUM(a) OVER (ORDER BY b ASC NULLS LAST) AS running_b
        FROM t
        ORDER BY b ASC NULLS LAST
    ";
    let ordered_plan = explain_physical(&cfg, ordered_sql);
    assert!(
        !ordered_plan.contains("SortExec"),
        "expected top SortExec elided by upstream unpartitioned Window ordering:\n{ordered_plan}"
    );
    let ordered_rows = collect_with_config(&cfg, ordered_sql);
    assert_eq!(ordered_rows.len(), 50);
    // Verify output is sorted ascending by `b`.
    for pair in ordered_rows.windows(2) {
        let ScalarValue::Int64(b0) = pair[0][1] else {
            panic!("expected Int64");
        };
        let ScalarValue::Int64(b1) = pair[1][1] else {
            panic!("expected Int64");
        };
        assert!(b0 <= b1, "output must remain sorted by b: {b0} <= {b1}");
    }
}

struct SkewSplitStats {
    rows: HashMap<String, u64>,
    ndvs: HashMap<(String, String), u64>,
}

impl StatisticsProvider for SkewSplitStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let n = *self.rows.get(table)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: n,
                source: Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, table: &str, col: &str) -> Option<ColumnStatistics> {
        let ndv = *self.ndvs.get(&(table.to_owned(), col.to_owned()))?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Exact {
                value: ndv,
                source: Provenance::Catalog,
            }),
            null_count: Some(0),
            ..Default::default()
        })
    }
}

fn make_i64_table(name: &str, cols: &[(&str, Vec<Option<i64>>)]) -> Arc<MemoryTableSource> {
    let mut fields = Vec::with_capacity(cols.len());
    let mut vecs = Vec::with_capacity(cols.len());
    for (col_name, vals) in cols {
        let has_null = vals.iter().any(Option::is_none);
        fields.push(Field::new(*col_name, DataType::Int64, has_null));
        let mut data = Vec::with_capacity(vals.len());
        let mut bm = goose_vector::MutableBitmap::with_capacity(vals.len());
        for v in vals {
            match v {
                Some(x) => {
                    data.push(*x);
                    bm.push(true);
                }
                None => {
                    data.push(0);
                    bm.push(false);
                }
            }
        }
        let nulls = has_null.then(|| bm.freeze());
        vecs.push(Vector::Flat(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&data),
            nulls,
        }));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RowVector::new(schema.clone(), vecs).unwrap();
    Arc::new(MemoryTableSource::new(name, (*schema).clone(), vec![batch]))
}

#[test]
fn costed_eager_left_join_multihop_filtered_dim_and_dual_side_split_sql_parity() {
    let eager_on = ExecutionConfig::default();
    let eager_off = ExecutionConfig::default()
        .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggEager));

    // Build M:N tables with NULL join keys, unmatched keys, all-NULL value groups, and duplicates:
    // `left_mn`: 2,000 rows, 10 distinct join keys (k in 0..9 + NULLs), 2 groups (lg in 0..1)
    // `right_mn`: 2,000 rows, 10 distinct join keys (k in 0..7 + 100..101 + NULLs), 2 groups (rg in
    // 0..1) -> Keys 8, 9 in left_mn are unmatched in LEFT JOIN!
    let mut lk = Vec::with_capacity(2_000);
    let mut lg = Vec::with_capacity(2_000);
    let mut lx = Vec::with_capacity(2_000);
    for i in 0..2_000_i64 {
        lk.push(if i % 50 == 0 { None } else { Some(i % 10) });
        lg.push(Some(i % 2));
        // Make group (k=7, lg=1) have all-NULL lx to verify NULL SUM/COUNT(col) handling.
        lx.push(if (i % 10 == 7 && i % 2 == 1) || i % 7 == 0 {
            None
        } else {
            Some((i % 37) - 10)
        });
    }
    let mut rk = Vec::with_capacity(2_000);
    let mut rg = Vec::with_capacity(2_000);
    let mut ry = Vec::with_capacity(2_000);
    for i in 0..2_000_i64 {
        let key = if i % 40 == 0 {
            None
        } else if i % 10 < 8 {
            Some(i % 10)
        } else {
            Some(100 + (i % 2))
        };
        rk.push(key);
        rg.push(Some(i % 2));
        ry.push(if i % 11 == 0 {
            None
        } else {
            Some((i % 29) - 5)
        });
    }
    // Small dimension for multi-hop + filtered dim tests.
    let mut dk = Vec::with_capacity(200);
    let mut df = Vec::with_capacity(200);
    let mut dg = Vec::with_capacity(200);
    for i in 0..200_i64 {
        dk.push(Some(i % 10));
        df.push(Some(i));
        dg.push(Some(i % 3));
    }

    let left_src = make_i64_table("left_mn", &[("k", lk), ("lg", lg), ("x", lx)]);
    let right_src = make_i64_table("right_mn", &[("k", rk), ("rg", rg), ("y", ry)]);
    let dim_src = make_i64_table("dim_f", &[("k", dk), ("f", df), ("dg", dg)]);

    let make_db = |cfg: &ExecutionConfig| {
        let mut ctx = SessionContext::with_config(cfg.clone());
        ctx.register_table("left_mn", left_src.clone());
        ctx.register_table("right_mn", right_src.clone());
        ctx.register_table("dim_f", dim_src.clone());
        Database::from_context(ctx)
    };

    let db_on = make_db(&eager_on);
    let db_off = make_db(&eager_off);

    let queries = [
        // 1. M:N INNER JOIN dual-side split with COUNT(*), COUNT(col), SUM, MIN, MAX on both sides.
        "SELECT l.lg, r.rg, COUNT(*), COUNT(l.x), COUNT(r.y), SUM(l.x), SUM(r.y), MIN(l.x), MAX(r.y)
         FROM left_mn l INNER JOIN right_mn r ON l.k = r.k
         GROUP BY l.lg, r.rg
         ORDER BY l.lg, r.rg",
        // 2. M:N LEFT JOIN dual-side split (unmatched keys 8, 9 + NULL join keys + all-NULL x group).
        "SELECT l.lg, r.rg, COUNT(*), COUNT(l.x), COUNT(r.y), SUM(l.x), SUM(r.y), MIN(l.x), MAX(r.y)
         FROM left_mn l LEFT JOIN right_mn r ON l.k = r.k
         GROUP BY l.lg, r.rg
         ORDER BY l.lg NULLS LAST, r.rg NULLS LAST",
        // 3. LEFT JOIN preserved-side eager pushdown with AVG (single-side Partial->Final).
        "SELECT l.lg, r.rg, COUNT(*), COUNT(l.x), SUM(l.x), MIN(l.x), MAX(l.x), ROUND(AVG(l.x), 6)
         FROM left_mn l LEFT JOIN right_mn r ON l.k = r.k
         GROUP BY l.lg, r.rg
         ORDER BY l.lg NULLS LAST, r.rg NULLS LAST",
        // 4. Filtered dimension (selective vs unselective) + multi-hop join tree.
        "SELECT l.lg, d.dg, COUNT(*), SUM(l.x), MIN(l.x), MAX(l.x)
         FROM left_mn l
         INNER JOIN dim_f d ON l.k = d.k
         WHERE d.f < 160
         GROUP BY l.lg, d.dg
         ORDER BY l.lg, d.dg",
        "SELECT l.lg, d.dg, COUNT(*), SUM(l.x)
         FROM left_mn l
         INNER JOIN dim_f d ON l.k = d.k
         WHERE d.f = 1
         GROUP BY l.lg, d.dg
         ORDER BY l.lg, d.dg",
        // 5. Negative safety guard: holistic / non-split aggregates (MEDIAN, STDDEV_SAMP) must stay exact.
        "SELECT l.lg, r.rg, MEDIAN(l.x), ROUND(STDDEV_SAMP(l.x), 6)
         FROM left_mn l LEFT JOIN right_mn r ON l.k = r.k
         GROUP BY l.lg, r.rg
         ORDER BY l.lg NULLS LAST, r.rg NULLS LAST",
    ];

    for sql in queries {
        let on_rows = collect_rows(&db_on, sql);
        let off_rows = collect_rows(&db_off, sql);
        assert_eq!(on_rows, off_rows, "SQL parity mismatch for:\n{sql}");
    }

    // Verify the physical planner actually selects DualSideSplit when M:N statistics are provided!
    let mut catalog: HashMap<String, Arc<dyn goose_vector::TableSource>> = HashMap::new();
    catalog.insert("left_mn".into(), left_src);
    catalog.insert("right_mn".into(), right_src);
    let mut rows_map = HashMap::new();
    rows_map.insert("left_mn".into(), 2_000);
    rows_map.insert("right_mn".into(), 2_000);
    let mut ndvs_map = HashMap::new();
    ndvs_map.insert(("left_mn".into(), "k".into()), 10);
    ndvs_map.insert(("left_mn".into(), "lg".into()), 2);
    ndvs_map.insert(("right_mn".into(), "k".into()), 10);
    ndvs_map.insert(("right_mn".into(), "rg".into()), 2);
    let stats = SkewSplitStats {
        rows: rows_map,
        ndvs: ndvs_map,
    };

    let sql = "SELECT l.lg, r.rg, COUNT(*), SUM(l.x), SUM(r.y)
               FROM left_mn l INNER JOIN right_mn r ON l.k = r.k
               GROUP BY l.lg, r.rg";
    let mut ctx = SessionContext::with_config(eager_on.clone());
    for (name, src) in &catalog {
        ctx.register_table(name.clone(), src.clone());
    }
    let logical = (*ctx.query_logical_plan(sql).unwrap()).clone();
    let optimized = Optimizer::new()
        .optimize_with_stats(logical, Some(&stats))
        .unwrap();
    let planner = PhysicalPlanner::new_with_stats(&eager_on, &catalog, Some(&stats));
    let phys = planner.plan_for_workers(&optimized, 1).unwrap();
    let phys_str = phys.display_tree();
    let hash_agg_count = phys_str.matches("HashAggExec").count();
    assert!(
        hash_agg_count >= 3,
        "expected DualSideSplit (2 pre-aggs below HashJoin + 1 outer HashAgg), got {hash_agg_count}:\n{phys_str}"
    );

    let exec_and_flatten = |plan: &goose_exec::PhysicalPlan,
                            cfg: &ExecutionConfig,
                            cat: &HashMap<String, Arc<dyn goose_vector::TableSource>>|
     -> Vec<Vec<ScalarValue>> {
        let exec_ctx = goose_exec::ExecutionContext::local(cfg, cat);
        let (batches, _) = goose_exec::execute_physical_plan(plan, &exec_ctx).unwrap();
        batches
            .iter()
            .flat_map(|b| {
                let d = b.compact();
                (0..d.num_rows)
                    .map(|r| d.columns.iter().map(|c| c.get_scalar(r)).collect())
                    .collect::<Vec<_>>()
            })
            .collect()
    };

    // P0-1a: LEFT JOIN with non-null-preserving expressions on nullable right side (`COALESCE`,
    // `CASE`, `IS NULL`) must NOT push into DualSideSplit and must match oracle exactly.
    let left_coalesce_sql = "SELECT
            l.lg,
            COALESCE(r.rg, -1) AS rg_c,
            COUNT(COALESCE(r.y, 1)) AS cnt_c,
            SUM(COALESCE(r.y, 1)) AS sum_c,
            MIN(COALESCE(r.y, 1)) AS min_c,
            COUNT(CASE WHEN r.y IS NULL THEN 1 ELSE r.y END) AS cnt_case
        FROM left_mn l
        LEFT JOIN right_mn r ON l.k = r.k
        GROUP BY l.lg, COALESCE(r.rg, -1)
        ORDER BY l.lg, rg_c";
    let lc_logical = (*ctx.query_logical_plan(left_coalesce_sql).unwrap()).clone();
    let lc_opt = Optimizer::new()
        .optimize_with_stats(lc_logical, Some(&stats))
        .unwrap();
    let lc_phys_on = planner.plan_for_workers(&lc_opt, 1).unwrap();
    let lc_phys_off = PhysicalPlanner::new_with_stats(&eager_off, &catalog, Some(&stats))
        .plan_for_workers(&lc_opt, 1)
        .unwrap();
    assert_eq!(
        lc_phys_on.display_tree().matches("HashAggExec").count(),
        1,
        "LEFT JOIN with non-null-preserving COALESCE/CASE on nullable side must decline DualSideSplit:\n{}",
        lc_phys_on.display_tree()
    );
    assert_eq!(
        exec_and_flatten(&lc_phys_on, &eager_on, &catalog),
        exec_and_flatten(&lc_phys_off, &eager_off, &catalog),
        "LEFT JOIN COALESCE/CASE parity mismatch"
    );

    // P0-1b: RIGHT JOIN with column-free constants (`COUNT(1)`, `SUM(1)`, `MIN(42)`, `GROUP BY 1`)
    // and unmatched right keys (`100`, `101`, `NULL`) must route constants to the preserved Right
    // side so unmatched right rows contribute `(1, 1, 42)` rather than `(0, NULL, NULL)`.
    let right_const_sql = "SELECT
            1 AS c_grp,
            r.rg,
            COUNT(1) AS cnt_1,
            SUM(1) AS sum_1,
            MIN(42) AS min_42,
            COUNT(*) AS cnt_star,
            SUM(r.y) AS sum_y
        FROM left_mn l
        RIGHT JOIN right_mn r ON l.k = r.k
        GROUP BY 1, r.rg
        ORDER BY r.rg";
    let rc_logical = (*ctx.query_logical_plan(right_const_sql).unwrap()).clone();
    let rc_opt = Optimizer::new()
        .optimize_with_stats(rc_logical, Some(&stats))
        .unwrap();
    let rc_phys_on = planner.plan_for_workers(&rc_opt, 1).unwrap();
    let rc_phys_off = PhysicalPlanner::new_with_stats(&eager_off, &catalog, Some(&stats))
        .plan_for_workers(&rc_opt, 1)
        .unwrap();
    assert!(
        rc_phys_on.display_tree().matches("HashAggExec").count() >= 3,
        "RIGHT JOIN with column-free constants on preserved side should allow DualSideSplit:\n{}",
        rc_phys_on.display_tree()
    );
    assert_eq!(
        exec_and_flatten(&rc_phys_on, &eager_on, &catalog),
        exec_and_flatten(&rc_phys_off, &eager_off, &catalog),
        "RIGHT JOIN column-free constants parity mismatch"
    );

    // P0-2: Distributed (`workers = 4`) guards for duplicate join keys (`ON l.k = r.k AND l.k =
    // r.k2`) and cross-type join keys (`Int64 = Float64`): DualSideSplit must decline and the
    // resulting physical plan must pass distributed verification cleanly.
    let mut r2_k = Vec::with_capacity(2_000);
    let mut r2_k2 = Vec::with_capacity(2_000);
    let mut r2_kf = Vec::with_capacity(2_000);
    let mut r2_rg = Vec::with_capacity(2_000);
    let mut r2_y = Vec::with_capacity(2_000);
    for i in 0..2_000_i64 {
        let key = i % 10;
        r2_k.push(Some(key));
        r2_k2.push(Some(key));
        r2_kf.push(key as f64);
        r2_rg.push(Some(i % 2));
        r2_y.push(Some((i % 17) - 3));
    }
    let r2_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("k2", DataType::Int64, false),
        Field::new("kf", DataType::Float64, false),
        Field::new("rg", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]));
    let r2_batch = RowVector::new(
        r2_schema.clone(),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &r2_k.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &r2_k2.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float64 {
                values: goose_vector::AlignedBuffer::from_slice(&r2_kf),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &r2_rg.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &r2_y.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let right2_src: Arc<dyn goose_vector::TableSource> = Arc::new(MemoryTableSource::new(
        "right_mn2",
        (*r2_schema).clone(),
        vec![r2_batch],
    ));
    let mut dist_catalog = catalog.clone();
    dist_catalog.insert("right_mn2".into(), right2_src.clone());
    let mut dist_rows = HashMap::new();
    dist_rows.insert("left_mn".into(), 2_000);
    dist_rows.insert("right_mn2".into(), 2_000);
    let mut dist_ndvs = HashMap::new();
    dist_ndvs.insert(("left_mn".into(), "k".into()), 10);
    dist_ndvs.insert(("left_mn".into(), "lg".into()), 2);
    dist_ndvs.insert(("right_mn2".into(), "k".into()), 10);
    dist_ndvs.insert(("right_mn2".into(), "k2".into()), 10);
    dist_ndvs.insert(("right_mn2".into(), "kf".into()), 10);
    dist_ndvs.insert(("right_mn2".into(), "rg".into()), 2);
    let dist_stats = SkewSplitStats {
        rows: dist_rows,
        ndvs: dist_ndvs,
    };

    let dist_cfg = ExecutionConfig::default()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedInProcess { num_workers: 4 });
    let mut dist_ctx = SessionContext::with_config(dist_cfg.clone());
    for (name, src) in &dist_catalog {
        dist_ctx.register_table(name.clone(), src.clone());
    }
    let dist_planner = PhysicalPlanner::new_with_stats(&dist_cfg, &dist_catalog, Some(&dist_stats));
    // Positive distributed M:N case: unique compatible join key `l.k = r.k` allows DualSideSplit
    // with symmetric `Exchange(Hash)` across 4 workers and passes distributed plan verification.
    let dist_ok_sql = "SELECT l.lg, r.rg, COUNT(*), SUM(l.x), SUM(r.y)
                       FROM left_mn l INNER JOIN right_mn2 r ON l.k = r.k
                       GROUP BY l.lg, r.rg";
    let d_ok_logical = (*dist_ctx.query_logical_plan(dist_ok_sql).unwrap()).clone();
    let d_ok_opt = Optimizer::for_worker_pool(4, 0)
        .optimize_with_stats(d_ok_logical, Some(&dist_stats))
        .unwrap();
    let d_ok_phys = dist_planner.plan_for_workers(&d_ok_opt, 4).unwrap();
    assert!(
        d_ok_phys.display_tree().matches("HashAggExec").count() >= 5,
        "workers=4 compatible unique join key should allow distributed DualSideSplit:\n{}",
        d_ok_phys.display_tree()
    );
    for dist_sql in [
        "SELECT l.lg, r.rg, COUNT(*), SUM(l.x), SUM(r.y)
         FROM left_mn l INNER JOIN right_mn2 r ON l.k = r.k AND l.k = r.k2
         GROUP BY l.lg, r.rg",
        "SELECT l.lg, r.rg, COUNT(*), SUM(l.x), SUM(r.y)
         FROM left_mn l INNER JOIN right_mn2 r ON l.k = r.kf
         GROUP BY l.lg, r.rg",
    ] {
        let d_logical = (*dist_ctx.query_logical_plan(dist_sql).unwrap()).clone();
        let d_opt = Optimizer::for_worker_pool(4, 0)
            .optimize_with_stats(d_logical, Some(&dist_stats))
            .unwrap();
        let d_phys = dist_planner.plan_for_workers(&d_opt, 4).unwrap();
        let d_tree = d_phys.display_tree();
        // Standard distributed agg has at most 2 HashAggExec (Partial + Final), not DualSideSplit's
        // 2 pre-agg pairs + outer agg (>= 5 HashAggExec in distributed mode).
        assert!(
            d_tree.matches("HashAggExec").count() <= 2,
            "workers=4 duplicate/cross-type join must decline DualSideSplit:\n{d_tree}"
        );
    }
}

#[test]
fn hypergraph_non_inner_join_reorder_sql_parity() {
    let cfg = ExecutionConfig::default();

    // Test all hypergraph cases (L-Asscom Left+Inner, Left+Semi, Left+Anti,
    // null-rejecting Left+Left, non-null-rejecting Left+Left OR, and A LEFT (B INNER C))
    // with NULL keys, duplicate keys, and unmatched rows.
    let base_ctes = "
        WITH fact AS (
            SELECT * FROM (VALUES
                (1, 10, 100),
                (1, 20, 101),
                (2, 10, 200),
                (3, 30, 300),
                (NULL, 10, 400),
                (4, NULL, 500)
            ) t(k1, k2, fv)
        ),
        big_dim AS (
            SELECT * FROM (VALUES
                (1, 1000),
                (1, 1001),
                (2, 2000),
                (NULL, 9999)
            ) t(k1, bv)
        ),
        tiny AS (
            SELECT * FROM (VALUES
                (10, 1),
                (10, 2),
                (30, 0),
                (NULL, 1)
            ) t(k2, flag)
        )
    ";

    let queries = [
        // 1. (fact LEFT JOIN big_dim) INNER JOIN tiny
        format!(
            "{base_ctes}
             SELECT fact.k1, fact.k2, fact.fv, big_dim.bv, tiny.flag
             FROM (fact LEFT JOIN big_dim ON fact.k1 = big_dim.k1)
             INNER JOIN tiny ON fact.k2 = tiny.k2
             ORDER BY fact.fv, big_dim.bv NULLS LAST, tiny.flag"
        ),
        // 2. (fact LEFT JOIN big_dim) with EXISTS (LeftSemi) on fact.k2
        format!(
            "{base_ctes}
             SELECT fact.k1, fact.k2, fact.fv, big_dim.bv
             FROM fact LEFT JOIN big_dim ON fact.k1 = big_dim.k1
             WHERE EXISTS (SELECT 1 FROM tiny WHERE tiny.k2 = fact.k2)
             ORDER BY fact.fv, big_dim.bv NULLS LAST"
        ),
        // 3. (fact LEFT JOIN big_dim) with NOT EXISTS (LeftAnti) on fact.k2
        format!(
            "{base_ctes}
             SELECT fact.k1, fact.k2, fact.fv, big_dim.bv
             FROM fact LEFT JOIN big_dim ON fact.k1 = big_dim.k1
             WHERE NOT EXISTS (SELECT 1 FROM tiny WHERE tiny.k2 = fact.k2)
             ORDER BY fact.fv, big_dim.bv NULLS LAST"
        ),
        // 4. Non-null-rejecting (fact LEFT JOIN big_dim) LEFT JOIN tiny ON big_dim.bv = tiny.k2 OR
        //    tiny.flag = 1
        format!(
            "{base_ctes}
             SELECT fact.fv, big_dim.bv, tiny.k2, tiny.flag
             FROM (fact LEFT JOIN big_dim ON fact.k1 = big_dim.k1)
             LEFT JOIN tiny ON big_dim.bv = tiny.k2 OR tiny.flag = 1
             ORDER BY fact.fv, big_dim.bv NULLS LAST, tiny.k2 NULLS LAST, tiny.flag NULLS LAST"
        ),
        // 5. fact LEFT JOIN (big_dim INNER JOIN tiny ON big_dim.k1 = tiny.flag)
        format!(
            "{base_ctes}
             SELECT fact.fv, big_dim.bv, tiny.k2
             FROM fact
             LEFT JOIN (big_dim INNER JOIN tiny ON big_dim.k1 = tiny.flag)
               ON fact.k1 = big_dim.k1
             ORDER BY fact.fv, big_dim.bv NULLS LAST, tiny.k2 NULLS LAST"
        ),
    ];

    let ctx = SessionContext::with_config(cfg.clone());
    for sql in &queries {
        let rows = collect_with_config(&cfg, sql);
        // Compare against running the exact same SQL with JoinReorder explicitly disabled.
        let logical = (*ctx.query_logical_plan(sql).unwrap()).clone();
        let opt_with = Optimizer::new().optimize(logical.clone()).unwrap();
        let opt_without = Optimizer::new()
            .without_rule("JoinReorder")
            .optimize(logical)
            .unwrap();
        let catalog = HashMap::new();
        let planner = PhysicalPlanner::new(&cfg, &catalog);
        let phys_with = planner.plan_for_workers(&opt_with, 1).unwrap();
        let phys_without = planner.plan_for_workers(&opt_without, 1).unwrap();
        let exec_ctx = goose_exec::ExecutionContext::local(&cfg, &catalog);
        let (exec_with, _) = goose_exec::execute_physical_plan(&phys_with, &exec_ctx).unwrap();
        let (exec_without, _) =
            goose_exec::execute_physical_plan(&phys_without, &exec_ctx).unwrap();
        let flatten = |batches: Vec<RowVector>| -> Vec<Vec<ScalarValue>> {
            batches
                .iter()
                .flat_map(|b| {
                    let d = b.compact();
                    (0..d.num_rows)
                        .map(|r| d.columns.iter().map(|c| c.get_scalar(r)).collect())
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        assert_eq!(
            flatten(exec_with),
            flatten(exec_without),
            "hypergraph parity mismatch:\n{sql}"
        );
        assert!(!rows.is_empty());
    }
}

#[test]
fn grouping_sets_preserve_join_column_identity() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE a AS SELECT * FROM (VALUES (1,10),(1,20),(2,5)) t(k,v)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE b AS SELECT * FROM (VALUES (1,100),(2,300)) t(k,v)")
        .unwrap();
    for groups in ["ROLLUP(a.k)", "CUBE(a.k)", "GROUPING SETS ((a.k), ())"] {
        let sql = format!(
            "query IIII
             SELECT a.k, SUM(a.v) AS sa, SUM(b.v) AS sb, SUM(b.v - a.v) AS d
             FROM a JOIN b ON a.k=b.k GROUP BY {groups} ORDER BY 1
             ----
             1 30 200 170
             2 5 300 295
             NULL 35 500 465

             query IIIRI
             SELECT a.k, MIN(b.v), MAX(b.v), AVG(b.v), COUNT(b.v)
             FROM a JOIN b ON a.k=b.k GROUP BY {groups} ORDER BY 1
             ----
             1 100 100 100 2
             2 300 300 300 1
             NULL 100 300 166.66666666666666 3"
        );
        goose_test_utils::run_slt_str(&mut ctx, &sql, groups).unwrap();
    }
}

#[test]
fn split_sum_narrows_after_join_and_regrouping() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().display();
    let mut ctx = SessionContext::new();
    for (name, cols) in [
        (
            "l",
            "i%10 k, i%2 g, CASE WHEN i%10=9 THEN 9223372036854775807 ELSE i%5 END x",
        ),
        ("r", "i%8 k, i%2 g, i%7 y"),
        (
            "c",
            "i%8 k, i%2 g, CASE WHEN i%8<4 THEN 9223372036854775807 ELSE -9223372036854775807 END x",
        ),
    ] {
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT {cols} FROM generate_series(0,1999) q(i))
             TO '{root}/{name}.parquet' WITH (FORMAT PARQUET)"
        ))
        .unwrap();
    }
    for mode in [
        goose_exec::ExecutionMode::Local,
        goose_exec::ExecutionMode::DistributedInProcess { num_workers: 4 },
    ] {
        let mut ctx =
            SessionContext::with_config(ExecutionConfig::default().with_execution_mode(mode));
        let l = format!("'{root}/l.parquet' l");
        let r = format!("'{root}/r.parquet' r");
        let c = format!("'{root}/c.parquet' l");
        let matched = "0 0 350000 200000\n1 1 300000 200000";
        let query = |from: &str| {
            format!(
                "SELECT l.g, r.g, SUM(l.x), COUNT(*) FROM {from}
                                          ON l.k=r.k GROUP BY l.g, r.g"
            )
        };
        for (from, expected) in [
            (format!("{l} JOIN {r}"), matched),
            (format!("{r} LEFT JOIN {l}"), matched),
            (format!("{c} LEFT JOIN {r}"), "0 0 0 250000\n1 1 0 250000"),
        ] {
            let sql = format!("query IIII rowsort\n{}\n----\n{expected}", query(&from));
            goose_test_utils::run_slt_str(&mut ctx, &sql, &from).unwrap();
        }
        let overflow = query(&format!("{l} LEFT JOIN {r}"));
        let sql = format!("statement error Overflow\n{overflow}");
        goose_test_utils::run_slt_str(&mut ctx, &sql, "preserved key").unwrap();
    }
}

#[test]
fn repeated_join_keys_align_by_hash_position() {
    let cfg = ExecutionConfig::default()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedInProcess { num_workers: 4 });
    assert_eq!(
        collect_with_config(
            &cfg,
            "SELECT COUNT(*) FROM (VALUES (1),(2),(3)) l(k)
        FULL JOIN (VALUES (1,1),(2,1),(4,4)) r(k,w) ON l.k=r.k AND l.k=r.w"
        ),
        [vec![ScalarValue::Int64(5)]]
    );
}
