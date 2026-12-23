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

use std::any::Any;
use std::sync::Arc;

use goose_control::ClusterState;
use goose_control::PoolConfig;
use goose_control::estimate_logical_scan_bytes;
use goose_control::routing::WorkerDemand;
use goose_control::routing::pays_for_exchange;
use goose_dataframe::SessionContext;
use goose_io::IoError;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

#[test]
fn routing_requires_parallel_work_to_cover_stage_costs() {
    assert!(!pays_for_exchange(1_000, 64, 4, 4, 0));
    assert!(pays_for_exchange(256, 64, 4, 8, 0));
    assert!(!pays_for_exchange(256, 64, 4, 8, 2));
    assert!(pays_for_exchange(1024, 64, 4, 8, 2));
    assert!(pays_for_exchange(32, 1, 8, 1, 3));
}

/// Integer column of a table that exists only as footer metadata.
struct Column {
    name: &'static str,
    min: i64,
    max: i64,
    stored_bytes: f64,
    /// Values one row group spans.
    group_span: i64,
}

fn key(name: &'static str, min: i64, max: i64, stored_bytes: f64) -> Column {
    Column {
        name,
        min,
        max,
        stored_bytes,
        group_span: max - min + 1,
    }
}

struct FooterOnly {
    name: &'static str,
    rows: u64,
    schema: Schema,
    columns: Vec<Column>,
}

impl FooterOnly {
    fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }
}

impl TableSource for FooterOnly {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.estimated_scan_input_bytes(None, &[])
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::ParquetFooter,
        })
    }

    fn estimated_decoded_column_bytes(&self, column: usize) -> Option<u64> {
        Some((self.columns[column].stored_bytes * self.rows as f64) as u64)
    }

    fn estimated_scan_input_bytes(&self, cols: Option<&[usize]>, _: &[Expr]) -> Option<u64> {
        let all: Vec<_> = (0..self.columns.len()).collect();
        cols.unwrap_or(&all)
            .iter()
            .map(|&i| self.estimated_decoded_column_bytes(i))
            .sum()
    }

    fn estimated_key_spread(&self, column: &str, _: &[Expr]) -> Option<f64> {
        let column = self.column(column)?;
        Some(column.group_span as f64 / (column.max - column.min + 1) as f64)
    }

    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        let column = self.column(column)?;
        Some((column.min.into(), column.max.into()))
    }

    fn column_stats(&self, column: &str) -> Option<goose_ir::ColumnStatistics> {
        let column = self.column(column)?;
        Some(goose_ir::ColumnStatistics {
            min_value: Some(ScalarValue::Int64(column.min)),
            max_value: Some(ScalarValue::Int64(column.max)),
            null_count: Some(0),
            distinct_count: Some(Estimate::Upper {
                limit: self.rows.min((column.max - column.min + 1) as u64),
                source: Provenance::ParquetFooter,
            }),
            ..Default::default()
        })
    }

    fn plan_morsels(
        &self,
        _: Option<&[usize]>,
        _: &[Expr],
        _: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        unreachable!("routing reads metadata only")
    }

    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        unreachable!("routing reads metadata only")
    }
}

/// A retail star of one terabyte: facts are stored in date order and spread items evenly.
fn terabyte_star() -> SessionContext {
    const ITEMS: i64 = 300_000;
    const FIRST_DAY: i64 = 2_450_816;
    const LAST_DAY: i64 = 2_452_642;
    let day = |name, last| Column {
        group_span: 2,
        ..key(name, FIRST_DAY, last, 0.1)
    };
    let tables = [
        (
            "item",
            ITEMS as u64,
            vec![
                key("i_sk", 1, ITEMS, 4.0),
                key("i_maker", 1, 1_000, 2.0),
                key("i_price", 0, 9_999, 2.0),
            ],
        ),
        (
            "day_dim",
            73_049,
            vec![
                key("d_sk", 2_415_022, 2_488_070, 4.0),
                key("d_date", 0, 73_048, 4.0),
                key("d_year", 1_900, 2_100, 0.1),
            ],
        ),
        (
            "inventory",
            783_000_000,
            vec![
                day("inv_day", 2_452_635),
                key("inv_item", 1, ITEMS, 0.5),
                key("inv_quantity", 0, 1_000, 1.3),
            ],
        ),
        (
            "sales",
            2_879_987_999,
            vec![
                day("s_day", LAST_DAY),
                key("s_item", 1, ITEMS, 2.4),
                key("s_customer", 1, 12_000_000, 3.0),
                key("s_amount", 0, 20_000, 2.0),
            ],
        ),
    ];
    let mut ctx = SessionContext::new();
    for (name, rows, columns) in tables {
        let fields = columns
            .iter()
            .map(|c| Field::new(c.name, DataType::Int64, false))
            .collect();
        ctx.register_table(
            name,
            Arc::new(FooterOnly {
                name,
                rows,
                schema: Schema::new(fields),
                columns,
            }),
        );
    }
    ctx
}

#[test]
fn terabyte_star_routes_by_the_bytes_joins_leave_to_read() {
    let ctx = terabyte_star();
    let catalog = ctx.effective_catalog();
    let cfg = PoolConfig::default();
    let cluster = Arc::new(ClusterState::new(cfg.scale_out_threshold_bytes));
    for i in 0..20 {
        super::pool::register(&cluster, &format!("w{i}"), &format!("addr{i}"));
    }
    let mut roster = cluster.healthy_workers();
    for worker in &mut roster {
        worker.cpu_cores = 8;
    }
    // Quota estimate, routed estimate, and the warm width granted by 5, 10 and 20 idle workers.
    let route = |sql: &str, barriers: usize| {
        let plan = ctx
            .query_logical_plan(sql)
            .unwrap()
            .try_map_plan(|plan| {
                ctx.optimizer()
                    .optimize_pre_routing(plan, Some(&ctx), false)
                    .map(|result| result.plan)
            })
            .unwrap();
        let full = estimate_logical_scan_bytes(&plan, &catalog);
        let routed = goose_exec::planner::estimate_joined_scan_work(&plan, &catalog, Some(&ctx));
        assert!(routed <= full, "{sql}");
        let splits = Some(20_000);
        let cold = cfg.needed(true, routed, splits);
        let widths = [5, 10, 20].map(|n| {
            if cold == 0 {
                return 0;
            }
            WorkerDemand::new(cold, routed, splits, 4, barriers).warm_width(
                &cfg,
                &roster[..n],
                n,
                cold.min(n),
            )
        });
        println!("full={full} routed={routed} cold={cold} widths={widths:?} {sql}");
        (full, routed, widths)
    };

    // Three joins, one grouping and one sort.
    let (full, routed, widths) = route(
        "SELECT i_sk, i_price FROM item, inventory, day_dim, sales \
         WHERE i_price BETWEEN 3000 AND 6000 AND i_maker IN (129, 270, 821, 423) \
           AND inv_item = i_sk AND d_sk = inv_day AND d_date BETWEEN 36000 AND 36060 \
           AND inv_quantity BETWEEN 100 AND 500 AND s_item = i_sk \
         GROUP BY i_sk, i_price ORDER BY i_sk",
        5,
    );
    assert!(full > 7 << 30, "{full}");
    assert!(routed < full / 50, "{routed}");
    assert_eq!(widths, [0; 3]);

    for (sql, barriers) in [
        (
            "SELECT s_customer, SUM(s_amount) FROM sales GROUP BY s_customer",
            1,
        ),
        // One year of days still leaves two fifths of the fact table to read.
        (
            "SELECT i_maker, SUM(s_amount) FROM sales, day_dim, item \
             WHERE s_day = d_sk AND s_item = i_sk AND d_year = 2000 GROUP BY i_maker",
            3,
        ),
        // Few items, but every row of each of them contributes to the sum.
        (
            "SELECT i_sk, SUM(s_amount) FROM sales, item \
             WHERE s_item = i_sk AND i_maker = 7 GROUP BY i_sk",
            2,
        ),
        // No selective input.
        (
            "SELECT s_customer, i_sk FROM sales, item WHERE s_item = i_sk \
             GROUP BY s_customer, i_sk",
            2,
        ),
    ] {
        let (_, routed, widths) = route(sql, barriers);
        assert!(routed > 4 << 30, "{routed} {sql}");
        assert_eq!(widths, [5, 10, 20], "{sql}");
    }
}
