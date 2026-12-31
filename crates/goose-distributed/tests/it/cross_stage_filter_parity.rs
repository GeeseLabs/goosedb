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

//! End-to-end parity of cross-stage date filters and declined scan filters on TCP workers.

use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::cluster::Coordinator;
use goose_distributed::cluster::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::PhysicalPlan;
use goose_io::ParquetTableSource;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::TableSource;

use super::rows::make_batch;

/// Parquet tables whose footers supply every planning statistic.
struct Tables {
    dir: tempfile::TempDir,
    catalog: HashMap<String, Arc<dyn TableSource>>,
}

impl Tables {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            catalog: HashMap::new(),
        }
    }

    /// Writes nullable integers, where `value(row, column)` is `None` for NULL.
    fn write(
        &mut self,
        name: &str,
        columns: &[&str],
        rows: i64,
        row_group: usize,
        value: impl Fn(i64, usize) -> Option<i64>,
    ) -> PhysicalPlan {
        let fields = columns
            .iter()
            .map(|name| Field::new(*name, DataType::Int64, true))
            .collect();
        let schema = Schema::new(fields).with_global_ids();
        let vectors = (0..columns.len())
            .map(|c| {
                (0..rows)
                    .map(|r| {
                        value(r, c).map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
                    })
                    .collect()
            })
            .collect();
        let path = self.dir.path().join(format!("{name}.parquet"));
        goose_io::write_parquet_file(&path, &schema, &[make_batch(&schema, vectors)], row_group)
            .unwrap();
        let source = ParquetTableSource::open(name, vec![path]).unwrap();
        self.catalog.insert(name.to_owned(), Arc::new(source));
        PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema),
        }
    }
}

fn exchange(input: PhysicalPlan, partitioning: Partitioning) -> PhysicalPlan {
    PhysicalPlan::Exchange {
        input: Box::new(input),
        partitioning,
    }
}

fn col_in(plan: &PhysicalPlan, name: &str) -> goose_ir::Expr {
    let schema = plan.schema();
    col_ref(schema.field(schema.index_of(name).unwrap()))
}

fn join(left: PhysicalPlan, right: PhysicalPlan, l: &str, r: &str) -> PhysicalPlan {
    let l_expr = col_in(&left, l);
    let r_expr = col_in(&right, r);
    PhysicalPlan::HashJoin {
        build_side: Default::default(),
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Inner,
        on: vec![(l_expr, r_expr)],
        null_equals_null: vec![false],
        filter: None,
        output_projection: None,
    }
}

fn equals_one(mut input: PhysicalPlan, column: &str) -> PhysicalPlan {
    let predicate = binary(col_in(&input, column), BinaryOp::Eq, lit(1i64));
    if let PhysicalPlan::Scan { spec } = &mut input {
        spec.filters.push(predicate.clone());
    }
    PhysicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}

/// Removes every exchange, leaving the plan a single node runs.
fn local(mut plan: PhysicalPlan) -> PhysicalPlan {
    while let PhysicalPlan::Exchange { input, .. } = plan {
        plan = *input;
    }
    plan.for_each_child_mut(|child| *child = local(child.clone()));
    plan
}

fn sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<String> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches)
        .unwrap()
        .compact();
    let mut rows: Vec<_> = (0..combined.num_rows)
        .map(|i| format!("{:?}", combined.get_row(i)))
        .collect();
    rows.sort();
    rows
}

/// Rows shuffled by the stage that scans `table`, after its scan filters.
fn shuffled_rows(profile: &ExecutionProfile, table: &str) -> u64 {
    fn scans(node: &ExecutionProfileNode, operator: &str) -> bool {
        node.operator.contains(operator) || node.children.iter().any(|n| scans(n, operator))
    }
    let operator = format!("ScanExec ({table})");
    profile
        .exchange_profiles
        .values()
        .find(|stage| scans(stage, &operator))
        .expect("the scan runs below the root stage")
        .metrics
        .rows_out
}

struct Cluster {
    workers: Vec<WorkerNode>,
    config: ExecutionConfig,
}

impl Cluster {
    fn start(broadcast_limit: u64) -> Self {
        let base = ExecutionConfig::default().with_num_drivers(2);
        let storage = goose_lakehouse::io_storage_provider;
        let workers: Vec<_> = (0..2)
            .map(|_| {
                WorkerNode::start_with_storage("127.0.0.1:0", base.clone(), storage()).unwrap()
            })
            .collect();
        let mut config = base.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
        config.aqe_enabled = true;
        config.aqe_broadcast_join_threshold_bytes = broadcast_limit;
        Self { workers, config }
    }

    /// Runs `plan` on the workers and checks its rows against a single node without exchanges.
    fn run(&self, plan: &PhysicalPlan, tables: &Tables) -> (Vec<String>, ExecutionProfile) {
        let (batches, profile) = Coordinator::execute(plan, &self.config, &tables.catalog).unwrap();
        let rows = sorted_rows(&plan.schema(), &batches);
        let config = ExecutionConfig::default().with_num_drivers(2);
        let (batches, _) =
            Coordinator::execute(&local(plan.clone()), &config, &tables.catalog).unwrap();
        assert_eq!(rows, sorted_rows(&plan.schema(), &batches));
        (rows, profile)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for worker in &mut self.workers {
            worker.stop();
        }
    }
}

#[test]
fn date_filter_reaches_the_converted_fact_scan_without_changing_results() {
    const DATES: i64 = 1_000;
    const ROWS_PER_DATE: i64 = 20;
    const FACT_ROWS: i64 = DATES * ROWS_PER_DATE;
    let cluster = Cluster::start(32 << 10);
    // Both layouts hold the same rows, one date per row group or every group with dates from
    // the whole domain. 200 of 1,000 dates are too many for the distinct-count rule, so only
    // the clustered layout publishes the date filter.
    let run = |clustered: bool| {
        let mut tables = Tables::new();
        let fact = tables.write(
            "fact",
            &["f_date", "f_demo", "f_id"],
            FACT_ROWS,
            ROWS_PER_DATE as usize,
            |row, column| {
                let id = if clustered {
                    row
                } else {
                    row * 7_919 % FACT_ROWS
                };
                match column {
                    // NULL keys on both joins.
                    0 => (id % 97 != 0).then_some(id / ROWS_PER_DATE),
                    1 => (id % 89 != 0).then_some(id * 7 % 4_000),
                    _ => Some(id),
                }
            },
        );
        // Four in five rows pass where the footer suggests one in two. The planned broadcast is
        // converted, and its output is over the limit, so the fact scan stays in its own stage.
        let demographics = tables.write(
            "demographics",
            &["d_demo", "d_status"],
            4_000,
            4_000,
            |row, column| {
                Some(if column == 0 {
                    row
                } else {
                    i64::from(row % 5 != 0)
                })
            },
        );
        let dates = tables.write(
            "dates",
            &["d_date", "d_year"],
            DATES,
            1_000,
            |row, column| Some(if column == 0 { row } else { row / 200 }),
        );
        let inner = join(
            fact,
            exchange(
                equals_one(demographics, "d_status"),
                Partitioning::Broadcast,
            ),
            "f_demo",
            "d_demo",
        );
        let plan = join(
            inner,
            exchange(equals_one(dates, "d_year"), Partitioning::Broadcast),
            "f_date",
            "d_date",
        );
        let (rows, profile) = cluster.run(&plan, &tables);
        assert_eq!(profile.aqe.broadcast_declines, 1, "{:?}", profile.aqe);
        (rows, shuffled_rows(&profile, "fact"))
    };
    let (filtered_rows, filtered) = run(true);
    let (unfiltered_rows, unfiltered) = run(false);
    assert_eq!(filtered_rows, unfiltered_rows);
    assert!(filtered_rows.len() > 1_000, "{}", filtered_rows.len());
    // One of five years survives in the shuffle only when the filter is published.
    assert!(
        filtered >= filtered_rows.len() as u64 && filtered * 4 < unfiltered,
        "filtered {filtered}, unfiltered {unfiltered}"
    );
}

#[test]
fn declined_scan_filter_keeps_results_whether_or_not_it_waits() {
    let cluster = Cluster::start(1 << 20);
    for (returns_rows, sales_rows, waits) in [(6_000, 40_000, false), (40_000, 6_000, true)] {
        let mut tables = Tables::new();
        let reasons = tables.write(
            "reasons",
            &["r_reason", "r_kind"],
            1_000,
            1_000,
            // The footer suggests a thousand kinds, but all reasons except one share a kind.
            |row, column| match column {
                0 => Some(row),
                _ => Some(if row == 0 { 1_000 } else { 1 }),
            },
        );
        let returns = tables.write(
            "returns",
            &["wr_order", "wr_reason"],
            returns_rows,
            1_000,
            |row, column| match column {
                0 => (row % 83 != 0).then_some(row % 6_000),
                _ => Some(row % 1_000),
            },
        );
        let sales = tables.write(
            "sales",
            &["ws_order", "ws_id"],
            sales_rows,
            1_000,
            |row, column| match column {
                0 => (row % 79 != 0).then_some(row % 6_000),
                _ => Some(row),
            },
        );
        let wr_order = col_in(&returns, "wr_order");
        let ws_order = col_in(&sales, "ws_order");
        let inner = join(
            exchange(returns, Partitioning::Hash(vec![wr_order], 2)),
            exchange(sales, Partitioning::Hash(vec![ws_order], 2)),
            "wr_order",
            "ws_order",
        );
        let plan = join(
            inner,
            exchange(equals_one(reasons, "r_kind"), Partitioning::Broadcast),
            "wr_reason",
            "r_reason",
        );
        let (rows, profile) = cluster.run(&plan, &tables);
        assert!(rows.len() > 30_000, "{}", rows.len());
        // Only a stage that waited for its peer prices broadcasting that peer.
        let priced = profile.aqe.broadcast_promotions + profile.aqe.broadcast_declines;
        assert_eq!(priced, u64::from(waits), "{:?}", profile.aqe);
    }
}
