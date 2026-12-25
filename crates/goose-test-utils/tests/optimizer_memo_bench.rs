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

use std::collections::BTreeMap;
use std::collections::HashMap;

use fastant::Instant;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::memo::MemoStats;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_optimizer::Optimizer;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

struct BenchTable {
    schema: Schema,
    rows: u64,
    file_bytes: u64,
    columns: HashMap<String, ColumnStatistics>,
}

struct BenchCatalog {
    tables: HashMap<String, BenchTable>,
}

fn count_u64(object: VariantRef<'_>, field: &str) -> u64 {
    match object.get_field(field).unwrap() {
        VariantRef::Int(n) => n.try_into().unwrap(),
        VariantRef::UInt(n) => n,
        _ => panic!("expected count for {field}"),
    }
}

fn parse_data_type(sql: &str) -> DataType {
    match sql {
        "INTEGER" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "DOUBLE" => DataType::Float64,
        "DATE" => DataType::Date32,
        "VARCHAR" => DataType::Utf8,
        _ => {
            let (precision, scale) = sql
                .strip_prefix("DECIMAL(")
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.split_once(','))
                .unwrap_or_else(|| panic!("unknown fixture type {sql}"));
            DataType::Decimal(precision.parse().unwrap(), scale.parse().unwrap())
        }
    }
}

impl BenchCatalog {
    fn load_tpcds_sf1() -> Self {
        let json = include_str!("../../../tests/optimizer/real_stats/tpcds_sf1_stats.json");
        let fixture = parse_json(json).unwrap();
        let tables_obj = fixture
            .as_ref()
            .get_field("tables")
            .unwrap()
            .as_object()
            .unwrap();
        let mut tables = HashMap::new();
        for (name, table) in tables_obj.iter() {
            let mut fields = Vec::new();
            let mut columns = HashMap::new();
            for col in table
                .get_field("columns")
                .unwrap()
                .as_array()
                .unwrap()
                .iter()
            {
                let col_name = col.get_field("name").unwrap().as_str().unwrap();
                let ty = parse_data_type(col.get_field("type").unwrap().as_str().unwrap());
                let VariantRef::Boolean(nullable) = col.get_field("nullable").unwrap() else {
                    panic!("invalid nullability for {name}.{col_name}");
                };
                let bound = |key| match col.get_field(key).unwrap() {
                    VariantRef::JsonNull => None,
                    VariantRef::String(s) => Some(
                        ScalarValue::Utf8(s.into())
                            .cast_to(&ty)
                            .unwrap_or_else(|e| panic!("{name}.{col_name} {key}={s}: {e}")),
                    ),
                    _ => panic!("invalid {key} for {name}.{col_name}"),
                };
                columns.insert(
                    col_name.to_owned(),
                    ColumnStatistics {
                        min_value: bound("min"),
                        max_value: bound("max"),
                        null_count: Some(count_u64(col, "null_count")),
                        nan_count: (!ty.is_float()).then_some(0),
                        distinct_count: Some(Estimate::Exact {
                            value: count_u64(col, "distinct_count"),
                            source: Provenance::ParquetFooter,
                        }),
                    },
                );
                fields.push(Field::new(col_name, ty, nullable));
            }
            tables.insert(
                name.to_owned(),
                BenchTable {
                    schema: Schema::new(fields),
                    rows: count_u64(table, "num_rows"),
                    file_bytes: count_u64(table, "file_bytes"),
                    columns,
                },
            );
        }
        Self { tables }
    }
}

impl SchemaProvider for BenchCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        Some(self.tables.get(name)?.schema.clone())
    }
}

impl StatisticsProvider for BenchCatalog {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let t = self.tables.get(table)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: t.rows,
                source: Provenance::ParquetFooter,
            }),
            total_byte_size: Some(t.file_bytes),
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        self.tables.get(table)?.columns.get(column).cloned()
    }

    fn integer_bounds(&self, table: &str, column: &str) -> Option<(i128, i128)> {
        let stats = self.tables.get(table)?.columns.get(column)?;
        Some((
            stats.min_value.as_ref()?.as_integer()?,
            stats.max_value.as_ref()?.as_integer()?,
        ))
    }
}

fn load_tpcds_plans(catalog: &BenchCatalog) -> Vec<(String, LogicalPlan)> {
    let queries = parse_json(include_str!(
        "../../../tests/optimizer/real_stats/tpcds_99_queries.json"
    ))
    .unwrap();
    let queries = queries.as_ref().as_object().unwrap();
    (1..=99)
        .map(|n| {
            let id = format!("DS{n:02}");
            let sql = queries.get(&id).and_then(|q| q.as_str()).unwrap();
            let SqlStatement::Query(plan) = sql_to_plan(sql, catalog).unwrap() else {
                panic!("expected query for {id}");
            };
            (id, plan)
        })
        .collect()
}

fn build_diamond_union_sql(depth: usize) -> String {
    let mut sql = String::from(
        "WITH c0 AS MATERIALIZED (SELECT ss_item_sk AS k, ss_customer_sk AS v FROM store_sales WHERE ss_quantity > 10)",
    );
    for i in 1..=depth {
        sql.push_str(&format!(
            ", c{i} AS MATERIALIZED (SELECT k, v FROM c{prev} UNION ALL SELECT k, v FROM c{prev})",
            prev = i - 1
        ));
    }
    sql.push_str(&format!(
        " SELECT COUNT(*), SUM(v) FROM c{depth} WHERE k > 5"
    ));
    sql
}

fn build_diamond_join_sql(depth: usize) -> String {
    let mut sql = String::from(
        "WITH c0 AS MATERIALIZED (SELECT ss_item_sk AS k, COUNT(*) AS v FROM store_sales GROUP BY ss_item_sk)",
    );
    for i in 1..=depth {
        sql.push_str(&format!(
            ", c{i} AS MATERIALIZED (SELECT a.k, a.v + b.v AS v FROM c{prev} a JOIN c{prev} b ON a.k = b.k)",
            prev = i - 1
        ));
    }
    sql.push_str(&format!(
        " SELECT COUNT(*), SUM(v) FROM c{depth} WHERE k > 5"
    ));
    sql
}

#[test]
#[ignore = "manual optimizer latency benchmark"]
fn benchmark_tpcds_99q_and_diamond_cte_20() {
    // Run on a 16 MiB stack matching real_stats_plans.rs.
    let handle = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let catalog = BenchCatalog::load_tpcds_sf1();
            let plans = load_tpcds_plans(&catalog);
            let opt = Optimizer::for_worker_pool(4, 10_000_000);

            // Warmup 1 pass.
            for (_, plan) in &plans {
                let _ = opt.optimize_with_stats(plan.clone(), Some(&catalog)).unwrap();
            }

            // 5 timed runs of all 99 TPC-DS queries.
            let mut totals_ms = Vec::new();
            let mut per_query_us: BTreeMap<String, Vec<u128>> = BTreeMap::new();
            for _ in 0..5 {
                let t0 = Instant::now();
                for (id, plan) in &plans {
                    let q0 = Instant::now();
                    let _ = opt.optimize_with_stats(plan.clone(), Some(&catalog)).unwrap();
                    per_query_us
                        .entry(id.clone())
                        .or_default()
                        .push(q0.elapsed().as_micros());
                }
                totals_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            totals_ms.sort_by(|a, b| a.total_cmp(b));
            let mut q_medians: Vec<(String, u128)> = per_query_us
                .into_iter()
                .map(|(id, mut v)| {
                    v.sort_unstable();
                    (id, v[v.len() / 2])
                })
                .collect();
            q_medians.sort_by_key(|(_, us)| *us);
            let p50 = q_medians[q_medians.len() / 2].1;
            let p95 = q_medians[(q_medians.len() * 95) / 100].1;
            let top5: Vec<_> = q_medians.iter().rev().take(5).collect();
            eprintln!(
                "TPC-DS 99q (5 runs): median={:.2}ms min={:.2}ms max={:.2}ms | per-query p50={}us p95={}us | top5={:?}",
                totals_ms[2],
                totals_ms[0],
                totals_ms[4],
                p50,
                p95,
                top5
            );

            // Aggregate MemoStats across 1 full TPC-DS 99q pass.
            let mut total_memo = MemoStats::default();
            for (_, plan) in &plans {
                let (_, memo) = opt
                    .optimize_with_stats_returning_memo(plan.clone(), Some(&catalog))
                    .unwrap();
                let stats = memo.stats();
                total_memo.intern_hits += stats.intern_hits;
                total_memo.intern_misses += stats.intern_misses;
                total_memo.prop_hits += stats.prop_hits;
                total_memo.prop_misses += stats.prop_misses;
                total_memo.stat_hits += stats.stat_hits;
                total_memo.stat_misses += stats.stat_misses;
                total_memo.rule_fixpoint_skips += stats.rule_fixpoint_skips;
                total_memo.subtree_skips += stats.subtree_skips;
            }
            eprintln!("TPC-DS 99q MemoStats: {total_memo:?}");

            // Per-rule breakdown on 1 full TPC-DS 99q pass.
            let mut rule_us: HashMap<&'static str, (u128, usize, usize)> = HashMap::new();
            for (_, plan) in &plans {
                let mut prev = Instant::now();
                let _ = opt
                    .optimize_with_observer(plan.clone(), Some(&catalog), |_, name, changed, _| {
                        let dt = prev.elapsed().as_micros();
                        let e = rule_us.entry(name).or_default();
                        e.0 += dt;
                        e.1 += 1;
                        if changed {
                            e.2 += 1;
                        }
                        prev = Instant::now();
                    })
                    .unwrap();
            }
            let mut rules_sorted: Vec<_> = rule_us.into_iter().collect();
            rules_sorted.sort_by_key(|a| std::cmp::Reverse(a.1.0));
            eprintln!("Top rules on TPC-DS 99q (us, calls, changed):");
            for (name, (us, calls, changed)) in rules_sorted.iter().take(12) {
                eprintln!("  {name:30} {:>8}us  calls={:<5} changed={}", us, calls, changed);
            }

            // 20-layer diamond CTE (UNION ALL and JOIN).
            for (label, sql) in [
                ("diamond_union_20", build_diamond_union_sql(20)),
                ("diamond_join_20", build_diamond_join_sql(20)),
            ] {
                let SqlStatement::Query(plan) = sql_to_plan(&sql, &catalog).unwrap() else {
                    panic!("expected query for {label}");
                };
                // Warmup
                let _ = opt.optimize_with_stats(plan.clone(), Some(&catalog)).unwrap();
                let mut runs_ms = Vec::new();
                for _ in 0..5 {
                    let t0 = Instant::now();
                    let _ = opt.optimize_with_stats(plan.clone(), Some(&catalog)).unwrap();
                    runs_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                runs_ms.sort_by(|a, b| a.total_cmp(b));
                let (_, d_memo) = opt
                    .optimize_with_stats_returning_memo(plan.clone(), Some(&catalog))
                    .unwrap();
                let d_stats = d_memo.stats();
                eprintln!(
                    "{label}: median={:.3}ms min={:.3}ms max={:.3}ms | memo={d_stats:?}",
                    runs_ms[2], runs_ms[0], runs_ms[4]
                );
            }
        })
        .unwrap();
    handle.join().unwrap();
}

fn empty_exec_catalog(
    catalog: &BenchCatalog,
) -> HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>> {
    catalog
        .tables
        .iter()
        .map(|(name, t)| {
            let src: std::sync::Arc<dyn goose_vector::TableSource> = std::sync::Arc::new(
                goose_vector::MemoryTableSource::new(name.clone(), t.schema.clone(), Vec::new()),
            );
            (name.clone(), src)
        })
        .collect()
}

#[test]
fn optimizer_memo_zero_copy_passthrough_to_physical_planner() {
    let catalog = BenchCatalog::load_tpcds_sf1();
    let exec_catalog = empty_exec_catalog(&catalog);
    let sql = "
        WITH ctr AS MATERIALIZED (
            SELECT sr_customer_sk AS ctr_customer_sk,
                   sr_store_sk AS ctr_store_sk,
                   SUM(sr_return_amt) AS ctr_total_return
            FROM store_returns
            JOIN date_dim ON sr_returned_date_sk = d_date_sk
            WHERE d_year = 2000
            GROUP BY sr_customer_sk, sr_store_sk
        )
        SELECT c_customer_id
        FROM ctr ctr1
        JOIN store ON s_store_sk = ctr1.ctr_store_sk
        JOIN customer ON ctr1.ctr_customer_sk = c_customer_sk
        WHERE ctr1.ctr_total_return > (
            SELECT AVG(ctr_total_return) * 1.2
            FROM ctr ctr2
            WHERE ctr1.ctr_store_sk = ctr2.ctr_store_sk
        )
        AND s_state = 'TN'
        ORDER BY c_customer_id
        LIMIT 100
    ";
    let SqlStatement::Query(logical) = sql_to_plan(sql, &catalog).unwrap() else {
        panic!("expected query");
    };

    let cfg = goose_exec::ExecutionConfig::default()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedInProcess { num_workers: 4 });
    let bcast = cfg.effective_broadcast_threshold_bytes(4);
    let opt = Optimizer::for_worker_pool(4, bcast);

    // Path 1: `optimize_with_stats_returning_memo` -> `PhysicalPlanner::plan_with_memo`
    let (opt_plan, mut memo) = opt
        .optimize_with_stats_returning_memo(logical.clone(), Some(&catalog))
        .unwrap();
    let before = memo.stats();
    let planner = goose_exec::PhysicalPlanner::new_with_stats(&cfg, &exec_catalog, Some(&catalog));
    let phys_warm = planner.plan_with_memo(&opt_plan, &mut memo, 4).unwrap();
    let after = memo.stats();
    assert!(
        after.intern_hits > before.intern_hits,
        "physical planner must hit optimizer-interned PlanIds: before={before:?} after={after:?}"
    );
    assert_eq!(
        after.intern_misses, before.intern_misses,
        "zero-copy memo passthrough should incur zero new intern misses: before={before:?} after={after:?}"
    );
    assert!(
        after.prop_hits > before.prop_hits,
        "physical planner should reuse cached LogicalProperties: before={before:?} after={after:?}"
    );
    phys_warm.verify_for_workers(4).unwrap();

    // Path 2: `optimize_pre_routing` -> `finalize_for_topology` -> `take_memo()` (goose-control
    // path)
    let prepared = opt
        .optimize_pre_routing(logical, Some(&catalog), false)
        .unwrap();
    let mut finalized = opt
        .finalize_for_topology(prepared, 4, bcast, Some(&catalog))
        .unwrap();
    let mut ctrl_memo = finalized.take_memo();
    let before_ctrl = ctrl_memo.stats();
    let (phys_ctrl, _, _) = planner
        .plan_optional_sink_with_memo_and_trace(
            &finalized.plan,
            None,
            &mut ctrl_memo,
            4,
            false,
            false,
        )
        .unwrap();
    let after_ctrl = ctrl_memo.stats();
    assert!(after_ctrl.intern_hits > before_ctrl.intern_hits);
    assert_eq!(after_ctrl.intern_misses, before_ctrl.intern_misses);
    assert_eq!(phys_ctrl.display_tree(), phys_warm.display_tree());
}

#[test]
#[ignore = "manual end-to-end physical planner compile-time benchmark"]
fn benchmark_physical_planner_tpcds_99q_warm_vs_cold_memo() {
    let handle = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let catalog = BenchCatalog::load_tpcds_sf1();
            let exec_catalog = empty_exec_catalog(&catalog);
            let plans = load_tpcds_plans(&catalog);

            for workers in [1usize, 4, 16] {
                let mode = if workers == 1 {
                    goose_exec::ExecutionMode::Local
                } else {
                    goose_exec::ExecutionMode::DistributedInProcess {
                        num_workers: workers,
                    }
                };
                let cfg = goose_exec::ExecutionConfig::default().with_execution_mode(mode);
                let bcast = cfg.effective_broadcast_threshold_bytes(workers);
                let opt = Optimizer::for_worker_pool(workers, bcast);
                let planner =
                    goose_exec::PhysicalPlanner::new_with_stats(&cfg, &exec_catalog, Some(&catalog));

                // Pre-optimize once with warm memos, and benchmark both logical+physical cold vs warm.
                let mut logical_ms = Vec::new();
                let mut phys_cold_ms = Vec::new();
                let mut phys_warm_ms = Vec::new();
                let mut warm_intern_hits = 0usize;
                let mut warm_intern_misses = 0usize;
                let mut warm_prop_hits = 0usize;
                let mut warm_prop_misses = 0usize;

                for run in 0..4 {
                    let t_log0 = Instant::now();
                    let mut optimized = Vec::with_capacity(plans.len());
                    for (_, plan) in &plans {
                        let (opt_p, memo) = opt
                            .optimize_with_stats_returning_memo(plan.clone(), Some(&catalog))
                            .unwrap();
                        optimized.push((opt_p, memo));
                    }
                    let log_elapsed = t_log0.elapsed().as_secs_f64() * 1000.0;

                    let t_cold0 = Instant::now();
                    for (opt_p, _) in &optimized {
                        let mut cold_memo = goose_ir::memo::PlanMemo::new();
                        let _ = planner.plan_with_memo(opt_p, &mut cold_memo, workers).unwrap();
                    }
                    let cold_elapsed = t_cold0.elapsed().as_secs_f64() * 1000.0;

                    let t_warm0 = Instant::now();
                    for (opt_p, memo) in &mut optimized {
                        let b = memo.stats();
                        let _ = planner.plan_with_memo(opt_p, memo, workers).unwrap();
                        if run == 3 {
                            let a = memo.stats();
                            warm_intern_hits += a.intern_hits - b.intern_hits;
                            warm_intern_misses += a.intern_misses - b.intern_misses;
                            warm_prop_hits += a.prop_hits - b.prop_hits;
                            warm_prop_misses += a.prop_misses - b.prop_misses;
                        }
                    }
                    let warm_elapsed = t_warm0.elapsed().as_secs_f64() * 1000.0;

                    if run > 0 {
                        logical_ms.push(log_elapsed);
                        phys_cold_ms.push(cold_elapsed);
                        phys_warm_ms.push(warm_elapsed);
                    }
                }
                logical_ms.sort_by(|a, b| a.total_cmp(b));
                phys_cold_ms.sort_by(|a, b| a.total_cmp(b));
                phys_warm_ms.sort_by(|a, b| a.total_cmp(b));
                let l_med = logical_ms[1];
                let c_med = phys_cold_ms[1];
                let w_med = phys_warm_ms[1];
                eprintln!(
                    "TPC-DS 99q w={workers:>2}: logical={l_med:.2}ms | phys_cold={c_med:.2}ms | phys_warm={w_med:.2}ms ({:.1}% of logical, saved {:.1}%) | warm_delta: intern={warm_intern_hits}h/{warm_intern_misses}m prop={warm_prop_hits}h/{warm_prop_misses}m",
                    (w_med / l_med) * 100.0,
                    ((c_med - w_med) / c_med) * 100.0,
                );
            }
        })
        .unwrap();
    handle.join().unwrap();
}
