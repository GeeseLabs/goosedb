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

//! Regression tests for costed eager partial aggregation around selective
//! filtered dimension joins (preserving runtime filter pushdown onto fact scans).

use std::collections::HashMap;
use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_exec::PhysicalPlan;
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
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

struct StaticStats {
    rows: HashMap<String, u64>,
    ndvs: HashMap<(String, String), u64>,
}

impl StatisticsProvider for StaticStats {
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

fn make_table(name: &str, cols: &[(&str, Vec<i64>)]) -> Arc<MemoryTableSource> {
    let mut fields = Vec::with_capacity(cols.len());
    let mut vecs = Vec::with_capacity(cols.len());
    for (col_name, vals) in cols {
        fields.push(Field::new(*col_name, DataType::Int64, false));
        vecs.push(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(vals),
            nulls: None,
        }));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RowVector::new(schema.clone(), vecs).unwrap();
    Arc::new(MemoryTableSource::new(name, (*schema).clone(), vec![batch]))
}

fn scan_under_agg(plan: &PhysicalPlan, table: &str) -> bool {
    match plan {
        PhysicalPlan::HashAgg { input, .. } => contains_scan(input, table),
        _ => false,
    }
}

fn contains_scan(plan: &PhysicalPlan, table: &str) -> bool {
    let mut found = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node
            && spec.table_name == table
        {
            found = true;
        }
    });
    found
}

fn has_partial_below_join_with_dim(plan: &PhysicalPlan, dim_table: &str, fact_table: &str) -> bool {
    let mut found = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::HashJoin { left, right, .. } = node {
            let left_dim = contains_scan(left, dim_table);
            let right_dim = contains_scan(right, dim_table);
            if (left_dim && scan_under_agg(right, fact_table))
                || (right_dim && scan_under_agg(left, fact_table))
            {
                found = true;
            }
        }
    });
    found
}

fn collect_rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = db.query(sql, &[]).unwrap().collect_with_profile().unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|r| dense.columns.iter().map(|c| c.get_scalar(r)).collect())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn eager_partial_declines_pushdown_below_selective_filtered_dim_and_keeps_unfiltered_dim() {
    // Fact table (store_sales-like): 10M rows in stats, joined with selective filtered
    // date_dim (d_year IN (2001, 2002)) and unfiltered customer dim.
    let ss_date: Vec<i64> = (0..1_000).map(|i| 1 + (i % 20)).collect();
    let ss_cust: Vec<i64> = (0..1_000).map(|i| 1 + (i % 50)).collect();
    let ss_amt: Vec<i64> = (0..1_000).map(|i| (i % 97) + 1).collect();
    let d_sk: Vec<i64> = (1..=20).collect();
    let d_year: Vec<i64> = (1..=20).map(|i| 1998 + (i % 5)).collect();
    let c_sk: Vec<i64> = (1..=50).collect();
    let c_bucket: Vec<i64> = (1..=50).map(|i| i % 10).collect();

    let ss_src = make_table(
        "store_sales",
        &[
            ("ss_sold_date_sk", ss_date),
            ("ss_customer_sk", ss_cust),
            ("ss_ext_list_price", ss_amt),
        ],
    );
    let d_src = make_table("date_dim", &[("d_date_sk", d_sk), ("d_year", d_year)]);
    let c_src = make_table(
        "customer",
        &[("c_customer_sk", c_sk), ("c_bucket", c_bucket)],
    );

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("store_sales".into(), ss_src.clone());
    catalog.insert("date_dim".into(), d_src.clone());
    catalog.insert("customer".into(), c_src.clone());

    let stats = StaticStats {
        rows: HashMap::from([
            ("store_sales".into(), 10_000_000),
            ("date_dim".into(), 73_049),
            ("customer".into(), 100_000),
        ]),
        ndvs: HashMap::from([
            (("store_sales".into(), "ss_sold_date_sk".into()), 1_823),
            (("store_sales".into(), "ss_customer_sk".into()), 100_000),
            (("date_dim".into(), "d_date_sk".into()), 73_049),
            (("date_dim".into(), "d_year".into()), 200),
            (("customer".into(), "c_customer_sk".into()), 100_000),
            (("customer".into(), "c_bucket".into()), 10),
        ]),
    };

    let sql = "
        SELECT c.c_customer_sk, c.c_bucket, d.d_year, SUM(s.ss_ext_list_price) AS total
        FROM store_sales s
        INNER JOIN date_dim d ON s.ss_sold_date_sk = d.d_date_sk
        INNER JOIN customer c ON s.ss_customer_sk = c.c_customer_sk
        WHERE d.d_year IN (2001, 2002)
        GROUP BY c.c_customer_sk, c.c_bucket, d.d_year
        ORDER BY c.c_customer_sk, d.d_year
    ";

    let cfg = ExecutionConfig::default();
    let mut ctx = SessionContext::with_config(cfg.clone());
    for (name, src) in &catalog {
        ctx.register_table(name.clone(), src.clone());
    }
    let logical = (*ctx.query_logical_plan(sql).unwrap()).clone();
    let optimized = Optimizer::new()
        .optimize_with_stats(logical, Some(&stats))
        .unwrap();
    let planner = PhysicalPlanner::new_with_stats(&cfg, &catalog, Some(&stats));
    let phys = planner.plan_for_workers(&optimized, 1).unwrap();
    let tree = phys.display_tree();
    assert!(
        !has_partial_below_join_with_dim(&phys, "date_dim", "store_sales"),
        "HashAgg(Partial) must not be pushed below selective filtered date_dim join:\n{tree}"
    );

    // SQL parity between AggEager on and off.
    let db_on = Database::from_context(ctx);
    let cfg_off = ExecutionConfig::default()
        .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggEager));
    let mut ctx_off = SessionContext::with_config(cfg_off);
    for (name, src) in &catalog {
        ctx_off.register_table(name.clone(), src.clone());
    }
    let db_off = Database::from_context(ctx_off);
    assert_eq!(collect_rows(&db_on, sql), collect_rows(&db_off, sql));
}
