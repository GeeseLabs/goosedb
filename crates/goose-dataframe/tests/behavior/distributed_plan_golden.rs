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

//! Golden distributed physical plan snapshots and layout-invariant regression gates.
//!
//! Runs pure logical optimization + physical planning + strict `StageDag` / `Layouts`
//! validation (zero disk I/O, zero worker startup) across:
//! - All 22 TPC-H queries against SF1000-proportion catalog statistics (`w = 1, 4, 16`)
//! - 20 complex multi-table analytic queries (8–12 table star/snowflake joins, left-smaller
//!   hash-repartition joins, medium builds across `w = 4 / 16 / 64`, shared CTEs, stacked
//!   witnesses, rollups, multi-distinct, windows, and mixed outer/semi/anti joins).
//!
//! Hard invariants verified on every plan:
//! 1. `workers == 1` produces zero `Exchange` nodes (no distributed tax on single-node).
//! 2. `workers > 1` passes `verify_plan_layouts` with `reject = true` (zero runtime layout repairs
//!    across every stage fragment and root fragment).
//! 3. Canonical plan summaries stay pinned in `tests/optimizer/distributed_plans/*.snap` so any
//!    unintended extra exchange, bad broadcast, or build-side regression surfaces as an explicit
//!    snapshot diff in default CI.

use std::any::Any;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use exn::Result;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::distributed::verify_plan_layouts;
use goose_exec::planner::BuildSide;
use goose_exec::planner::LeftBuild;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_sample::SampleDataset;
use goose_sample::SampleTableSource;
use goose_sample::lookup_sample_query;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;
const KIB: u64 = 1024;

#[derive(Clone)]
struct SyntheticTable {
    name: String,
    schema: Schema,
    rows: u64,
    bytes: u64,
    ndvs: HashMap<String, u64>,
}

impl SyntheticTable {
    fn new(name: &str, schema: Schema, rows: u64, bytes: u64, ndvs: &[(&str, u64)]) -> Self {
        Self {
            name: name.to_owned(),
            schema,
            rows,
            bytes,
            ndvs: ndvs.iter().map(|&(c, v)| (c.to_owned(), v)).collect(),
        }
    }

    fn col_stats(&self, column: &str) -> Option<ColumnStatistics> {
        let ndv = self.ndvs.get(column).copied()?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Point {
                value: ndv,
                source: Provenance::Catalog,
            }),
            null_count: Some(0),
            ..Default::default()
        })
    }
}

impl TableSource for SyntheticTable {
    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Point {
            value: self.rows,
            source: Provenance::Catalog,
        })
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(self.rows)
    }

    fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
        self.col_stats(column)
    }

    fn plan_morsels(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        Ok((Vec::new(), ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        _morsel: &IoMorsel,
        _batch_size: usize,
    ) -> Result<Vec<RowVector>, IoError> {
        Ok(Vec::new())
    }
}

struct SyntheticCatalog {
    tables: HashMap<String, Arc<SyntheticTable>>,
    sources: HashMap<String, Arc<dyn TableSource>>,
}

impl SyntheticCatalog {
    fn from_tables(tables: Vec<SyntheticTable>) -> Self {
        let mut map = HashMap::with_capacity(tables.len());
        let mut sources: HashMap<String, Arc<dyn TableSource>> =
            HashMap::with_capacity(tables.len());
        for t in tables {
            let name = t.name.clone();
            let arc = Arc::new(t);
            sources.insert(name.clone(), arc.clone());
            map.insert(name, arc);
        }
        Self {
            tables: map,
            sources,
        }
    }

    fn tpch_sf1000() -> Self {
        let tpch_schema = |name: &str| {
            SampleTableSource::new(name, SampleDataset::Tpch, name, 0.01, 42)
                .unwrap_or_else(|e| panic!("open sample schema {name}: {e}"))
                .schema()
                .clone()
        };
        Self::from_tables(vec![
            SyntheticTable::new(
                "region",
                tpch_schema("region"),
                5,
                KIB,
                &[("r_regionkey", 5), ("r_name", 5)],
            ),
            SyntheticTable::new(
                "nation",
                tpch_schema("nation"),
                25,
                2 * KIB,
                &[("n_nationkey", 25), ("n_regionkey", 5), ("n_name", 25)],
            ),
            SyntheticTable::new(
                "supplier",
                tpch_schema("supplier"),
                10_000_000,
                508 * MIB,
                &[("s_suppkey", 10_000_000), ("s_nationkey", 25)],
            ),
            SyntheticTable::new(
                "customer",
                tpch_schema("customer"),
                150_000_000,
                8 * GIB,
                &[
                    ("c_custkey", 150_000_000),
                    ("c_nationkey", 25),
                    ("c_mktsegment", 5),
                ],
            ),
            SyntheticTable::new(
                "part",
                tpch_schema("part"),
                200_000_000,
                4_100 * MIB,
                &[
                    ("p_partkey", 200_000_000),
                    ("p_brand", 25),
                    ("p_type", 150),
                    ("p_size", 50),
                    ("p_container", 40),
                ],
            ),
            SyntheticTable::new(
                "partsupp",
                tpch_schema("partsupp"),
                800_000_000,
                28_100 * MIB,
                &[("ps_partkey", 200_000_000), ("ps_suppkey", 10_000_000)],
            ),
            SyntheticTable::new(
                "orders",
                tpch_schema("orders"),
                1_500_000_000,
                42_500 * MIB,
                &[
                    ("o_orderkey", 1_500_000_000),
                    ("o_custkey", 100_000_000),
                    ("o_orderstatus", 3),
                    ("o_orderdate", 2_406),
                    ("o_orderpriority", 5),
                ],
            ),
            SyntheticTable::new(
                "lineitem",
                tpch_schema("lineitem"),
                6_000_000_000,
                165 * GIB,
                &[
                    ("l_orderkey", 1_500_000_000),
                    ("l_partkey", 200_000_000),
                    ("l_suppkey", 10_000_000),
                    ("l_returnflag", 3),
                    ("l_linestatus", 2),
                    ("l_shipdate", 2_526),
                    ("l_commitdate", 2_466),
                    ("l_receiptdate", 2_554),
                    ("l_shipinstruct", 4),
                    ("l_shipmode", 7),
                ],
            ),
        ])
    }

    fn analytic_sf1000() -> Self {
        let i64_f = |n: &str| Field::new(n, DataType::Int64, false);
        let i64_n = |n: &str| Field::new(n, DataType::Int64, true);
        let f64_f = |n: &str| Field::new(n, DataType::Float64, false);
        let str_f = |n: &str| Field::new(n, DataType::Utf8, false);
        let dec_f = |n: &str| Field::new(n, DataType::Decimal(15, 2), false);

        Self::from_tables(vec![
            SyntheticTable::new(
                "fact_store",
                Schema::new(vec![
                    i64_f("ticket_id"),
                    i64_f("date_id"),
                    i64_f("item_id"),
                    i64_n("cust_id"),
                    i64_n("demo_id"),
                    i64_f("store_id"),
                    i64_f("promo_id"),
                    i64_f("channel_id"),
                    i64_f("qty"),
                    dec_f("net_paid"),
                    dec_f("net_profit"),
                ]),
                2_880_000_000,
                145 * GIB,
                &[
                    ("ticket_id", 240_000_000),
                    ("date_id", 1_823),
                    ("item_id", 300_000),
                    ("cust_id", 12_000_000),
                    ("demo_id", 1_920_800),
                    ("store_id", 1_000),
                    ("promo_id", 1_500),
                    ("channel_id", 100),
                ],
            ),
            SyntheticTable::new(
                "fact_catalog",
                Schema::new(vec![
                    i64_f("order_id"),
                    i64_f("date_id"),
                    i64_f("item_id"),
                    i64_n("cust_id"),
                    i64_f("promo_id"),
                    i64_f("channel_id"),
                    i64_f("qty"),
                    dec_f("net_paid"),
                    f64_f("item_id_f64"),
                ]),
                1_440_000_000,
                82 * GIB,
                &[
                    ("order_id", 160_000_000),
                    ("date_id", 1_823),
                    ("item_id", 300_000),
                    ("cust_id", 12_000_000),
                    ("promo_id", 1_500),
                    ("channel_id", 100),
                    ("item_id_f64", 300_000),
                ],
            ),
            SyntheticTable::new(
                "fact_web",
                Schema::new(vec![
                    i64_f("order_id"),
                    i64_f("date_id"),
                    i64_f("item_id"),
                    i64_n("cust_id"),
                    i64_f("promo_id"),
                    i64_f("channel_id"),
                    i64_f("qty"),
                    dec_f("net_paid"),
                ]),
                720_000_000,
                41 * GIB,
                &[
                    ("order_id", 60_000_000),
                    ("date_id", 1_823),
                    ("item_id", 300_000),
                    ("cust_id", 12_000_000),
                    ("promo_id", 1_500),
                    ("channel_id", 100),
                ],
            ),
            SyntheticTable::new(
                "fact_returns",
                Schema::new(vec![
                    i64_f("ticket_id"),
                    i64_f("return_date_id"),
                    i64_f("item_id"),
                    i64_n("cust_id"),
                    i64_f("store_id"),
                    i64_f("reason_id"),
                    dec_f("return_amt"),
                ]),
                288_000_000,
                14 * GIB,
                &[
                    ("ticket_id", 140_000_000),
                    ("return_date_id", 2_000),
                    ("item_id", 300_000),
                    ("cust_id", 12_000_000),
                    ("store_id", 1_000),
                    ("reason_id", 65),
                ],
            ),
            SyntheticTable::new(
                "dim_customer",
                Schema::new(vec![
                    i64_f("cust_id"),
                    i64_f("addr_id"),
                    i64_f("demo_id"),
                    str_f("cust_tier"),
                    i64_f("birth_year"),
                ]),
                12_000_000,
                960 * MIB,
                &[
                    ("cust_id", 12_000_000),
                    ("addr_id", 6_000_000),
                    ("demo_id", 1_920_800),
                    ("cust_tier", 5),
                    ("birth_year", 70),
                ],
            ),
            SyntheticTable::new(
                "dim_address",
                Schema::new(vec![
                    i64_f("addr_id"),
                    str_f("state"),
                    str_f("zip"),
                    str_f("country"),
                ]),
                6_000_000,
                420 * MIB,
                &[
                    ("addr_id", 6_000_000),
                    ("state", 51),
                    ("zip", 10_000),
                    ("country", 20),
                ],
            ),
            SyntheticTable::new(
                "dim_demographics",
                Schema::new(vec![
                    i64_f("demo_id"),
                    str_f("gender"),
                    str_f("marital"),
                    str_f("education"),
                    i64_f("income_band"),
                ]),
                1_920_800,
                96 * MIB,
                &[
                    ("demo_id", 1_920_800),
                    ("gender", 2),
                    ("marital", 5),
                    ("education", 7),
                    ("income_band", 20),
                ],
            ),
            SyntheticTable::new(
                "dim_item",
                Schema::new(vec![
                    i64_f("item_id"),
                    str_f("brand"),
                    str_f("category"),
                    str_f("class"),
                    dec_f("current_price"),
                ]),
                300_000,
                72 * MIB,
                &[
                    ("item_id", 300_000),
                    ("brand", 700),
                    ("category", 10),
                    ("class", 100),
                ],
            ),
            SyntheticTable::new(
                "dim_date",
                Schema::new(vec![
                    i64_f("date_id"),
                    i64_f("d_year"),
                    i64_f("d_moy"),
                    i64_f("d_qoy"),
                    i64_f("d_day_seq"),
                ]),
                73_049,
                4 * MIB,
                &[
                    ("date_id", 73_049),
                    ("d_year", 200),
                    ("d_moy", 12),
                    ("d_qoy", 4),
                    ("d_day_seq", 73_049),
                ],
            ),
            SyntheticTable::new(
                "dim_store",
                Schema::new(vec![
                    i64_f("store_id"),
                    str_f("store_state"),
                    str_f("store_region"),
                ]),
                1_000,
                160 * KIB,
                &[
                    ("store_id", 1_000),
                    ("store_state", 50),
                    ("store_region", 10),
                ],
            ),
            SyntheticTable::new(
                "dim_promo",
                Schema::new(vec![
                    i64_f("promo_id"),
                    str_f("promo_channel"),
                    str_f("promo_name"),
                ]),
                1_500,
                200 * KIB,
                &[
                    ("promo_id", 1_500),
                    ("promo_channel", 4),
                    ("promo_name", 1_500),
                ],
            ),
            SyntheticTable::new(
                "dim_channel",
                Schema::new(vec![
                    i64_f("channel_id"),
                    str_f("channel_name"),
                    str_f("channel_group"),
                ]),
                100,
                16 * KIB,
                &[
                    ("channel_id", 100),
                    ("channel_name", 100),
                    ("channel_group", 5),
                ],
            ),
        ])
    }
}

impl SchemaProvider for SyntheticCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.tables.get(name).map(|t| t.schema.clone())
    }
}

impl StatisticsProvider for SyntheticCatalog {
    fn table_stats(&self, table_name: &str) -> Option<TableStatistics> {
        let t = self.tables.get(table_name)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Point {
                value: t.rows,
                source: Provenance::Catalog,
            }),
            total_byte_size: Some(t.bytes),
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        self.tables.get(table)?.col_stats(column)
    }
}

fn plan_sql(catalog: &SyntheticCatalog, sql: &str, workers: usize) -> PhysicalPlan {
    let stmt = sql_to_plan(sql, catalog).unwrap_or_else(|e| panic!("bind failed: {e}\nSQL: {sql}"));
    let SqlStatement::Query(logical) = stmt else {
        panic!("expected query statement for SQL: {sql}");
    };
    let config = ExecutionConfig {
        num_drivers: 8,
        hash_partitions: 32,
        execution_mode: if workers > 1 {
            ExecutionMode::DistributedTcp {
                worker_addrs: (0..workers)
                    .map(|i| format!("127.0.0.1:{}", 19_000 + i))
                    .collect(),
            }
        } else {
            ExecutionMode::Local
        },
        ..ExecutionConfig::default()
    };
    let opt = Optimizer::for_worker_pool(workers, config.broadcast_threshold_bytes)
        .optimize_with_stats(logical, Some(catalog))
        .unwrap_or_else(|e| panic!("optimize failed (w={workers}): {e}\nSQL: {sql}"));
    plan_logical(catalog, &opt, &config, workers)
}

fn plan_logical(
    catalog: &SyntheticCatalog,
    opt: &LogicalPlan,
    config: &ExecutionConfig,
    workers: usize,
) -> PhysicalPlan {
    PhysicalPlanner::new_with_stats(config, &catalog.sources, Some(catalog))
        .plan_for_workers(opt, workers)
        .unwrap_or_else(|e| panic!("physical plan failed (w={workers}): {e}"))
}

#[derive(Default)]
struct PlanSummary {
    ex_hash: usize,
    ex_bcast: usize,
    ex_single: usize,
    ex_rr: usize,
    joins: Vec<String>,
    aggs: Vec<String>,
    windows: Vec<String>,
    distincts: Vec<String>,
    cte_defs: usize,
    cte_refs: Vec<String>,
    has_topn: bool,
    has_sort: bool,
}

fn part_tag(p: &Partitioning) -> String {
    match p {
        Partitioning::Hash(keys, _) => format!("H({})", keys.len()),
        Partitioning::Broadcast => "B".to_owned(),
        Partitioning::Single => "S".to_owned(),
        Partitioning::RoundRobin(_) => "RR".to_owned(),
    }
}

fn inner_source_tag(plan: &PhysicalPlan) -> String {
    match plan {
        PhysicalPlan::Scan { spec } => spec.table_name.clone(),
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Exchange { input, .. } => inner_source_tag(input),
        PhysicalPlan::HashAgg { mode, .. } => format!("Agg({})", agg_tag(mode)),
        PhysicalPlan::HashJoin { .. } => "Join".to_owned(),
        PhysicalPlan::Union { .. } => "Union".to_owned(),
        PhysicalPlan::CteRef { .. } => "Cte".to_owned(),
        _ => "Sub".to_owned(),
    }
}

fn direct_exchange_tag(plan: &PhysicalPlan) -> String {
    match plan {
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => format!("{}:{}", part_tag(partitioning), inner_source_tag(input)),
        PhysicalPlan::CteRef {
            partitioning: Some(p),
            ..
        } => format!("Cte({})", part_tag(p)),
        PhysicalPlan::CteRef {
            partitioning: None, ..
        } => "Cte".to_owned(),
        PhysicalPlan::Scan { spec } => format!("Scan({})", spec.table_name),
        PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
            direct_exchange_tag(input)
        }
        PhysicalPlan::HashAgg { mode, .. } => format!("Agg({})", agg_tag(mode)),
        PhysicalPlan::HashJoin { .. } => "Join".to_owned(),
        PhysicalPlan::Union { .. } => "Union".to_owned(),
        _ => "Sub".to_owned(),
    }
}

fn join_type_tag(jt: JoinType) -> &'static str {
    match jt {
        JoinType::Inner => "Inner",
        JoinType::Left => "Left",
        JoinType::Right => "Right",
        JoinType::Full => "Full",
        JoinType::Cross => "Cross",
        JoinType::LeftSemi => "LSemi",
        JoinType::RightSemi => "RSemi",
        JoinType::LeftAnti => "LAnti",
        JoinType::LeftMark => "LMark",
        JoinType::LeftMarkIn => "LMarkIn",
        JoinType::Single => "Single",
    }
}

fn build_side_tag(bs: &BuildSide) -> &'static str {
    match bs {
        BuildSide::Right => "R",
        BuildSide::Left(LeftBuild::Witness(_)) => "L:Wit",
        BuildSide::Left(LeftBuild::Membership { .. }) => "L:Mem",
    }
}

fn agg_tag(mode: &HashAggMode) -> &'static str {
    match mode {
        HashAggMode::Single => "S",
        HashAggMode::Partial => "P",
        HashAggMode::Final => "F",
        HashAggMode::Rollup => "R",
        HashAggMode::RollupPartial(_) => "RP",
        HashAggMode::RollupPrunedPartial(_) => "RPP",
    }
}

fn collect_summary(plan: &PhysicalPlan, out: &mut PlanSummary) {
    match plan {
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => {
            match partitioning {
                Partitioning::Hash(_, _) => out.ex_hash += 1,
                Partitioning::Broadcast => out.ex_bcast += 1,
                Partitioning::Single => out.ex_single += 1,
                Partitioning::RoundRobin(_) => out.ex_rr += 1,
            }
            collect_summary(input, out);
        }
        PhysicalPlan::HashJoin {
            build_side,
            left,
            right,
            join_type,
            on,
            ..
        } => {
            out.joins.push(format!(
                "{}(k={},b={},{}+{})",
                join_type_tag(*join_type),
                on.len(),
                build_side_tag(build_side),
                direct_exchange_tag(left),
                direct_exchange_tag(right),
            ));
            collect_summary(left, out);
            collect_summary(right, out);
        }
        PhysicalPlan::AsofJoin { left, right, .. } => {
            out.joins.push(format!(
                "Asof({}+{})",
                direct_exchange_tag(left),
                direct_exchange_tag(right),
            ));
            collect_summary(left, out);
            collect_summary(right, out);
        }
        PhysicalPlan::HashAgg { input, mode, .. } => {
            out.aggs.push(agg_tag(mode).to_owned());
            collect_summary(input, out);
        }
        PhysicalPlan::Window {
            input,
            partial,
            partition_limit,
            ..
        } => {
            let tag = match (*partial, partition_limit.is_some()) {
                (true, true) => "P:Lim",
                (true, false) => "P",
                (false, true) => "G:Lim",
                (false, false) => "G",
            };
            out.windows.push(tag.to_owned());
            collect_summary(input, out);
        }
        PhysicalPlan::Distinct { input, partial } => {
            out.distincts
                .push(if *partial { "P" } else { "G" }.to_owned());
            collect_summary(input, out);
        }
        PhysicalPlan::WithCtes { ctes, body } => {
            out.cte_defs += ctes.len();
            for def in ctes {
                collect_summary(&def.plan, out);
            }
            collect_summary(body, out);
        }
        PhysicalPlan::CteRef { partitioning, .. } => {
            out.cte_refs.push(
                partitioning
                    .as_ref()
                    .map_or_else(|| "Any".to_owned(), part_tag),
            );
        }
        PhysicalPlan::TopN { input, .. } => {
            out.has_topn = true;
            collect_summary(input, out);
        }
        PhysicalPlan::Sort { input, .. } => {
            out.has_sort = true;
            collect_summary(input, out);
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => collect_summary(input, out),
        PhysicalPlan::Union { inputs, .. } | PhysicalPlan::SetOperation { inputs, .. } => {
            for input in inputs {
                collect_summary(input, out);
            }
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            collect_summary(base, out);
            collect_summary(step, out);
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => {}
    }
}

fn summarize_plan(plan: &PhysicalPlan) -> (usize, String) {
    let mut s = PlanSummary::default();
    collect_summary(plan, &mut s);
    let total_ex = s.ex_hash + s.ex_bcast + s.ex_single + s.ex_rr;
    let mut line = format!(
        "ex={total_ex}(H:{},B:{},S:{},RR:{})",
        s.ex_hash, s.ex_bcast, s.ex_single, s.ex_rr
    );
    if !s.joins.is_empty() {
        let _ = write!(line, " joins=[{}]", s.joins.join(", "));
    }
    if !s.aggs.is_empty() {
        let _ = write!(line, " aggs=[{}]", s.aggs.join(","));
    }
    if !s.windows.is_empty() {
        let _ = write!(line, " win=[{}]", s.windows.join(","));
    }
    if !s.distincts.is_empty() {
        let _ = write!(line, " dist=[{}]", s.distincts.join(","));
    }
    if s.cte_defs > 0 || !s.cte_refs.is_empty() {
        let _ = write!(
            line,
            " cte=(defs:{},refs:[{}])",
            s.cte_defs,
            s.cte_refs.join(",")
        );
    }
    if s.has_topn {
        line.push_str(" topn");
    }
    if s.has_sort {
        line.push_str(" sort");
    }
    (total_ex, line)
}

fn check_and_render_suite(
    catalog: &SyntheticCatalog,
    queries: &[(String, String)],
    worker_widths: &[usize],
) -> String {
    let mut out = String::new();
    for (qid, sql) in queries {
        let _ = writeln!(out, "=== {qid} ===");
        for &w in worker_widths {
            let plan = plan_sql(catalog, sql, w);
            let (total_ex, summary) = summarize_plan(&plan);
            if w == 1 {
                assert_eq!(
                    total_ex,
                    0,
                    "{qid} at w=1 must emit zero Exchange nodes, got: {summary}\n{}",
                    plan.display_tree()
                );
            } else {
                verify_plan_layouts(&plan, w, &catalog.sources).unwrap_or_else(|e| {
                    panic!(
                        "{qid} at w={w} failed strict layout validation: {e}\n{}",
                        plan.display_tree()
                    )
                });
            }
            let _ = writeln!(out, "  w={w:<2} {summary}");
        }
    }
    out
}

fn analytic_queries() -> Vec<(String, String)> {
    vec![
        // A01: 8-table star/snowflake inner join (beyond 7-table DP limit)
        (
            "A01_star_8_tables".to_owned(),
            "SELECT d.d_year, i.category, s.store_state, p.promo_channel, ch.channel_group,
                    a.state, SUM(f.net_paid) AS rev
             FROM fact_store f
             JOIN dim_date d ON f.date_id = d.date_id
             JOIN dim_item i ON f.item_id = i.item_id
             JOIN dim_store s ON f.store_id = s.store_id
             JOIN dim_promo p ON f.promo_id = p.promo_id
             JOIN dim_channel ch ON f.channel_id = ch.channel_id
             JOIN dim_customer c ON f.cust_id = c.cust_id
             JOIN dim_address a ON c.addr_id = a.addr_id
             WHERE d.d_year = 2001 AND i.category = 'Electronics'
             GROUP BY d.d_year, i.category, s.store_state, p.promo_channel, ch.channel_group, a.state"
                .to_owned(),
        ),
        // A02: 10-table multi-fact snowflake join
        (
            "A02_snowflake_10_tables".to_owned(),
            "SELECT d.d_year, i.brand, s.store_region, a.state, dm.education,
                    SUM(f.net_paid) AS sales, SUM(r.return_amt) AS ret
             FROM fact_store f
             JOIN fact_returns r ON f.ticket_id = r.ticket_id AND f.item_id = r.item_id
             JOIN dim_date d ON f.date_id = d.date_id
             JOIN dim_item i ON f.item_id = i.item_id
             JOIN dim_store s ON f.store_id = s.store_id
             JOIN dim_promo p ON f.promo_id = p.promo_id
             JOIN dim_channel ch ON f.channel_id = ch.channel_id
             JOIN dim_customer c ON f.cust_id = c.cust_id
             JOIN dim_address a ON c.addr_id = a.addr_id
             JOIN dim_demographics dm ON c.demo_id = dm.demo_id
             WHERE d.d_year = 2002 AND dm.gender = 'F'
             GROUP BY d.d_year, i.brand, s.store_region, a.state, dm.education"
                .to_owned(),
        ),
        // A03: 12-table full schema multi-fact join
        (
            "A03_full_12_tables".to_owned(),
            "SELECT d.d_year, i.category, s.store_state, a.country,
                    SUM(fs.net_paid) AS store_rev, SUM(fc.net_paid) AS cat_rev, SUM(fw.net_paid) AS web_rev
             FROM fact_store fs
             JOIN fact_returns fr ON fs.ticket_id = fr.ticket_id AND fs.item_id = fr.item_id
             JOIN fact_catalog fc ON fs.item_id = fc.item_id AND fs.cust_id = fc.cust_id
             JOIN fact_web fw ON fs.item_id = fw.item_id AND fs.cust_id = fw.cust_id
             JOIN dim_date d ON fs.date_id = d.date_id
             JOIN dim_item i ON fs.item_id = i.item_id
             JOIN dim_store s ON fs.store_id = s.store_id
             JOIN dim_promo p ON fs.promo_id = p.promo_id
             JOIN dim_channel ch ON fs.channel_id = ch.channel_id
             JOIN dim_customer c ON fs.cust_id = c.cust_id
             JOIN dim_address a ON c.addr_id = a.addr_id
             JOIN dim_demographics dm ON c.demo_id = dm.demo_id
             WHERE d.d_year = 2001 AND p.promo_channel = 'web' AND ch.channel_group = 'direct'
             GROUP BY d.d_year, i.category, s.store_state, a.country"
                .to_owned(),
        ),
        // A04: Left-smaller-than-right hash-repartition inner join above broadcast threshold
        (
            "A04_left_smaller_hash_repart".to_owned(),
            "SELECT a.state, COUNT(*) AS cnt, SUM(r.return_amt) AS tot
             FROM dim_address a
             JOIN dim_customer c ON a.addr_id = c.addr_id
             JOIN fact_returns r ON c.cust_id = r.cust_id
             GROUP BY a.state"
                .to_owned(),
        ),
        // A05: Medium build tables (72 MiB / 96 MiB) joined with 145 GiB fact across w=4,16,64
        (
            "A05_medium_build_broadcast_scale".to_owned(),
            "SELECT i.brand, dm.education, SUM(f.net_paid) AS rev
             FROM fact_store f
             JOIN dim_item i ON f.item_id = i.item_id
             JOIN dim_demographics dm ON f.demo_id = dm.demo_id
             GROUP BY i.brand, dm.education"
                .to_owned(),
        ),
        // A06: 3-channel UNION ALL + LEFT JOIN returns + GROUP BY
        (
            "A06_three_channel_union_left_join".to_owned(),
            "SELECT item_id, SUM(net_qty) AS total_qty, SUM(net_amt) AS total_amt
             FROM (
               SELECT fs.item_id, fs.qty AS net_qty, fs.net_paid - COALESCE(fr.return_amt, 0) AS net_amt
               FROM fact_store fs
               LEFT JOIN fact_returns fr ON fs.ticket_id = fr.ticket_id AND fs.item_id = fr.item_id
               JOIN dim_date d ON fs.date_id = d.date_id
               WHERE d.d_year = 2001
               UNION ALL
               SELECT fc.item_id, fc.qty AS net_qty, fc.net_paid AS net_amt
               FROM fact_catalog fc
               JOIN dim_date d ON fc.date_id = d.date_id
               WHERE d.d_year = 2001
               UNION ALL
               SELECT fw.item_id, fw.qty AS net_qty, fw.net_paid AS net_amt
               FROM fact_web fw
               JOIN dim_date d ON fw.date_id = d.date_id
               WHERE d.d_year = 2001
             ) u
             GROUP BY item_id"
                .to_owned(),
        ),
        // A07: Grouped dedup FULL OUTER JOIN + conditional global presence counts
        (
            "A07_grouped_full_outer_presence".to_owned(),
            "WITH s AS (
               SELECT cust_id, item_id FROM fact_store
               JOIN dim_date d ON fact_store.date_id = d.date_id
               WHERE d.d_year = 2001
               GROUP BY cust_id, item_id
             ),
             c AS (
               SELECT cust_id, item_id FROM fact_catalog
               JOIN dim_date d ON fact_catalog.date_id = d.date_id
               WHERE d.d_year = 2001
               GROUP BY cust_id, item_id
             )
             SELECT SUM(CASE WHEN s.cust_id IS NOT NULL AND c.cust_id IS NULL THEN 1 ELSE 0 END) AS s_only,
                    SUM(CASE WHEN s.cust_id IS NULL AND c.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS c_only,
                    SUM(CASE WHEN s.cust_id IS NOT NULL AND c.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS both_cnt
             FROM s FULL OUTER JOIN c ON s.cust_id = c.cust_id AND s.item_id = c.item_id"
                .to_owned(),
        ),
        // A08: Shared CTE self-join on same key (co-location preservation)
        (
            "A08_shared_cte_same_key".to_owned(),
            "WITH yearly AS MATERIALIZED (
               SELECT f.cust_id, d.d_year, SUM(f.net_paid) AS rev
               FROM fact_store f
               JOIN dim_date d ON f.date_id = d.date_id
               WHERE d.d_year IN (2001, 2002)
               GROUP BY f.cust_id, d.d_year
             )
             SELECT y1.cust_id, y1.rev AS r1, y2.rev AS r2
             FROM yearly y1
             JOIN yearly y2 ON y1.cust_id = y2.cust_id
             WHERE y1.d_year = 2001 AND y2.d_year = 2002 AND y2.rev > y1.rev"
                .to_owned(),
        ),
        // A09: Multi-consumer shared CTE with different join keys
        (
            "A09_shared_cte_different_keys".to_owned(),
            "WITH base AS MATERIALIZED (
               SELECT f.cust_id, f.item_id, f.net_paid
               FROM fact_store f
               JOIN dim_date d ON f.date_id = d.date_id
               WHERE d.d_year = 2001
             )
             SELECT a.cust_id, a.tot_c, b.tot_i
             FROM (
               SELECT b1.cust_id, SUM(b1.net_paid) AS tot_c
               FROM base b1
               JOIN dim_customer c ON b1.cust_id = c.cust_id
               GROUP BY b1.cust_id
             ) a
             JOIN (
               SELECT b2.cust_id, SUM(b2.net_paid) AS tot_i
               FROM base b2
               JOIN fact_returns r ON b2.item_id = r.item_id
               GROUP BY b2.cust_id
             ) b ON a.cust_id = b.cust_id"
                .to_owned(),
        ),
        // A10: Multi-hop Join -> Join -> Agg key alignment
        (
            "A10_multihop_join_agg_alignment".to_owned(),
            "SELECT fs.cust_id, SUM(fs.net_paid) AS s_rev, SUM(fc.net_paid) AS c_rev
             FROM fact_store fs
             JOIN fact_catalog fc ON fs.cust_id = fc.cust_id AND fs.item_id = fc.item_id
             JOIN dim_customer c ON fs.cust_id = c.cust_id
             WHERE c.cust_tier = 'gold'
             GROUP BY fs.cust_id"
                .to_owned(),
        ),
        // A11: UNION ALL -> HashJoin on shared key
        (
            "A11_union_to_join".to_owned(),
            "SELECT u.cust_id, c.cust_tier, SUM(u.net_paid) AS rev
             FROM (
               SELECT cust_id, net_paid FROM fact_store
               UNION ALL
               SELECT cust_id, net_paid FROM fact_web
             ) u
             JOIN dim_customer c ON u.cust_id = c.cust_id
             GROUP BY u.cust_id, c.cust_tier"
                .to_owned(),
        ),
        // A12: Stacked EXISTS + NOT EXISTS witness joins on same fact table
        (
            "A12_stacked_witness_exists_not_exists".to_owned(),
            "SELECT c.cust_id, c.cust_tier
             FROM dim_customer c
             WHERE EXISTS (
               SELECT 1 FROM fact_store f
               WHERE f.cust_id = c.cust_id AND f.qty > 5
             )
             AND NOT EXISTS (
               SELECT 1 FROM fact_store f2
               WHERE f2.cust_id = c.cust_id AND f2.net_profit < 0
             )"
                .to_owned(),
        ),
        // A13: Cascading ROLLUP + ORDER BY LIMIT (split/pruned rollup)
        (
            "A13_rollup_topn".to_owned(),
            "SELECT i.category, i.brand, s.store_state, SUM(f.net_paid) AS rev
             FROM fact_store f
             JOIN dim_item i ON f.item_id = i.item_id
             JOIN dim_store s ON f.store_id = s.store_id
             JOIN dim_date d ON f.date_id = d.date_id
             WHERE d.d_year = 2001
             GROUP BY ROLLUP (i.category, i.brand, s.store_state)
             ORDER BY rev DESC
             LIMIT 100"
                .to_owned(),
        ),
        // A14: Multi-DISTINCT aggregates + GROUPING SETS
        (
            "A14_multi_distinct_grouping_sets".to_owned(),
            "SELECT s.store_state, i.category,
                    COUNT(DISTINCT f.cust_id) AS uniq_custs,
                    COUNT(DISTINCT f.item_id) AS uniq_items,
                    SUM(f.net_paid) AS rev
             FROM fact_store f
             JOIN dim_store s ON f.store_id = s.store_id
             JOIN dim_item i ON f.item_id = i.item_id
             GROUP BY GROUPING SETS ((s.store_state, i.category), (s.store_state))"
                .to_owned(),
        ),
        // A15: Partitioned Window + partition top-k filter
        (
            "A15_window_partition_limit".to_owned(),
            "SELECT item_id, date_id, rev
             FROM (
               SELECT f.item_id, f.date_id, SUM(f.net_paid) AS rev,
                      ROW_NUMBER() OVER (PARTITION BY f.item_id ORDER BY SUM(f.net_paid) DESC) AS rn
               FROM fact_store f
               GROUP BY f.item_id, f.date_id
             ) ranked
             WHERE rn <= 5"
                .to_owned(),
        ),
        // A16: Mixed LEFT + LEFT SEMI + LEFT ANTI multi-table join
        (
            "A16_mixed_outer_semi_anti".to_owned(),
            "SELECT f.cust_id, SUM(f.net_paid - COALESCE(r.return_amt, 0)) AS net_rev
             FROM fact_store f
             LEFT JOIN fact_returns r ON f.ticket_id = r.ticket_id AND f.item_id = r.item_id
             JOIN dim_date d ON f.date_id = d.date_id
             WHERE d.d_year = 2001
               AND f.cust_id IN (SELECT cust_id FROM dim_customer WHERE cust_tier = 'gold')
               AND f.item_id NOT IN (SELECT item_id FROM fact_web WHERE qty > 50)
             GROUP BY f.cust_id"
                .to_owned(),
        ),
        // A17: Cross-side inner-join OR disjunction (NarrowJoinProject + distributed)
        (
            "A17_cross_side_or_disjunction".to_owned(),
            "SELECT a.zip, SUM(f.net_paid) AS rev
             FROM fact_store f
             JOIN dim_customer c ON f.cust_id = c.cust_id
             JOIN dim_address a ON c.addr_id = a.addr_id
             JOIN dim_date d ON f.date_id = d.date_id
             WHERE d.d_year = 2001
               AND (SUBSTR(a.zip, 1, 5) IN ('85669', '86197', '88274')
                    OR a.state IN ('CA', 'WA', 'GA')
                    OR f.net_paid > 500)
             GROUP BY a.zip"
                .to_owned(),
        ),
        // A18: Eager partial aggregation below dimension joins
        (
            "A18_eager_partial_agg".to_owned(),
            "SELECT s.store_region, d.d_qoy, SUM(f.net_paid) AS rev, COUNT(*) AS cnt
             FROM fact_store f
             JOIN dim_store s ON f.store_id = s.store_id
             JOIN dim_date d ON f.date_id = d.date_id
             WHERE d.d_year = 2001
             GROUP BY s.store_region, d.d_qoy"
                .to_owned(),
        ),
        // A19: Non-equi range join + RIGHT JOIN
        (
            "A19_non_equi_and_right_join".to_owned(),
            "SELECT d.d_year, COUNT(*) AS cnt
             FROM fact_returns r
             RIGHT JOIN dim_date d
               ON r.return_date_id >= d.date_id AND r.return_date_id <= d.date_id + 30
             WHERE d.d_year = 2001
             GROUP BY d.d_year"
                .to_owned(),
        ),
        // A20: Int64=Float64 coerced join key + DISTINCT + UNION ALL + TopN
        (
            "A20_coerced_key_distinct_union_topn".to_owned(),
            "SELECT DISTINCT item_id, rev
             FROM (
               SELECT fc.item_id, fc.net_paid AS rev
               FROM fact_catalog fc
               JOIN dim_item i ON fc.item_id_f64 = i.item_id
               WHERE i.category = 'Books'
               UNION ALL
               SELECT fw.item_id, fw.net_paid AS rev
               FROM fact_web fw
               JOIN dim_item i ON fw.item_id = i.item_id
               WHERE i.category = 'Books'
             ) u
             ORDER BY rev DESC
             LIMIT 50"
                .to_owned(),
        ),
    ]
}

#[test]
fn distributed_plan_golden_tpch_22q() {
    let catalog = SyntheticCatalog::tpch_sf1000();
    let queries: Vec<(String, String)> = (1..=22)
        .map(|nr| {
            let qid = format!("Q{nr:02}");
            let sql = lookup_sample_query("tpch", nr)
                .unwrap_or_else(|e| panic!("lookup tpch Q{nr:02}: {e}"))
                .to_owned();
            (qid, sql)
        })
        .collect();
    let rendered = check_and_render_suite(&catalog, &queries, &[1, 4, 16]);
    insta::with_settings!(
        {
            snapshot_path => "../../../../tests/optimizer/distributed_plans",
            prepend_module_to_snapshot => false,
            omit_expression => true
        },
        {
            insta::assert_snapshot!("tpch_sf1000_22q", rendered);
        }
    );
}

#[test]
fn distributed_plan_golden_analytic_20q() {
    let catalog = SyntheticCatalog::analytic_sf1000();
    let queries = analytic_queries();
    let rendered = check_and_render_suite(&catalog, &queries, &[1, 4, 16, 64]);
    insta::with_settings!(
        {
            snapshot_path => "../../../../tests/optimizer/distributed_plans",
            prepend_module_to_snapshot => false,
            omit_expression => true
        },
        {
            insta::assert_snapshot!("analytic_sf1000_20q", rendered);
        }
    );
}
