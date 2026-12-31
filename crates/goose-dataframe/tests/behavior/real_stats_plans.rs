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

//! Plan one, four and sixteen workers from SF1 metadata alone. Each snapshot case
//! shows the SQL beside its physical plans. Small on-disk tables separately exercise
//! ingestion and pruning through the public SQL path.

use std::any::Any;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::thread;

use goose_distributed::verify_plan_layouts;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::planner::BuildSide;
use goose_io::ParquetTableSource;
use goose_io::StreamingParquetWriter;
use goose_io::write_parquet_file;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_optimizer::Optimizer;
use goose_sample::lookup_sample_query;
use goose_session::SessionContext;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use tempfile::TempDir;

use crate::rows::collect_rows;
use crate::rows::rows_from_columns;
use crate::sql_fixture::SqlFixture;

pub(crate) struct RealStatsCatalog {
    sources: HashMap<String, Arc<dyn TableSource>>,
}

struct StatsTable {
    name: String,
    schema: Schema,
    parquet: ParquetTableSource,
    rows: u64,
    file_bytes: u64,
    columns: HashMap<String, ColumnStatistics>,
}

fn count(object: VariantRef<'_>, field: &str) -> u64 {
    match object.get_field(field).unwrap() {
        VariantRef::Int(n) => n.try_into().unwrap(),
        VariantRef::UInt(n) => n,
        _ => panic!("expected a count for {field}"),
    }
}

fn data_type(sql: &str) -> DataType {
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

impl StatsTable {
    fn new(name: &str, table: VariantRef<'_>) -> Self {
        let mut fields = Vec::new();
        let mut columns = HashMap::new();
        for col in table
            .get_field("columns")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
        {
            let column = col.get_field("name").unwrap().as_str().unwrap();
            let ty = data_type(col.get_field("type").unwrap().as_str().unwrap());
            let VariantRef::Boolean(nullable) = col.get_field("nullable").unwrap() else {
                panic!("invalid nullability for {name}.{column}");
            };
            let bound = |key| match col.get_field(key).unwrap() {
                VariantRef::JsonNull => None,
                VariantRef::String(s) => Some(
                    ScalarValue::Utf8(s.into())
                        .cast_to(&ty)
                        .unwrap_or_else(|err| panic!("{name}.{column} {key}={s}: {err}")),
                ),
                _ => panic!("invalid {key} for {name}.{column}"),
            };
            columns.insert(
                column.to_owned(),
                ColumnStatistics {
                    min_value: bound("min"),
                    max_value: bound("max"),
                    null_count: Some(count(col, "null_count")),
                    nan_count: (!ty.is_float()).then_some(0),
                    distinct_count: Some(Estimate::Exact {
                        value: count(col, "distinct_count"),
                        source: Provenance::ParquetFooter,
                    }),
                },
            );
            fields.push(Field::new(column, ty, nullable));
        }
        // Ask the real reader which predicates it can absorb. Only the schema
        // goes into this in-memory footer, all estimates come from the fixture.
        let schema = Schema::new(fields);
        let footer = StreamingParquetWriter::new_in_memory(&schema, 1)
            .unwrap()
            .finish_to_bytes()
            .unwrap();
        Self {
            name: name.to_owned(),
            schema,
            parquet: ParquetTableSource::from_bytes(name, footer.into()).unwrap(),
            rows: count(table, "num_rows"),
            file_bytes: count(table, "file_bytes"),
            columns,
        }
    }
}

impl TableSource for StatsTable {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn supports_distributed_scan(&self) -> bool {
        true
    }
    fn supports_stable_rescan(&self) -> bool {
        true
    }
    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        self.parquet.supports_exact_filter(expr)
    }
    fn supports_unprojected_filters(&self) -> bool {
        self.parquet.supports_unprojected_filters()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.file_bytes)
    }
    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::ParquetFooter,
        })
    }
    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(self.rows)
    }
    fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
        self.columns.get(column).cloned()
    }
    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        let stats = self.columns.get(column)?;
        Some((
            stats.min_value.as_ref()?.as_integer()?,
            stats.max_value.as_ref()?.as_integer()?,
        ))
    }

    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        panic!("planning attempted to scan {}", self.name)
    }

    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        panic!("planning attempted to read {}", self.name)
    }
}

impl SchemaProvider for RealStatsCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        Some(self.sources.get(name)?.schema().clone())
    }
}

impl StatisticsProvider for RealStatsCatalog {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let source = self.sources.get(table)?;
        Some(TableStatistics {
            num_rows: source.estimated_row_count(),
            total_byte_size: source.estimated_size_bytes(),
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        self.sources.get(table)?.column_stats(column)
    }

    fn integer_bounds(&self, table: &str, column: &str) -> Option<(i128, i128)> {
        self.sources.get(table)?.integer_bounds(column)
    }
}

impl RealStatsCatalog {
    pub(crate) fn load(json: &str, expected_tables: usize) -> Self {
        let fixture = parse_json(json).unwrap();
        let tables = fixture
            .as_ref()
            .get_field("tables")
            .unwrap()
            .as_object()
            .unwrap();
        assert_eq!(tables.len(), expected_tables);
        let sources = tables
            .iter()
            .map(|(name, table)| {
                let source: Arc<dyn TableSource> = Arc::new(StatsTable::new(name, table));
                (name.to_owned(), source)
            })
            .collect();
        Self { sources }
    }

    fn render_suite(&self, queries: &[(String, &str)]) -> String {
        // Deeply nested subqueries need more than the test harness stack.
        // Join contiguous chunks in input order so scheduling never orders the snapshot.
        let threads = GlobalContext::current().available_parallelism().min(4);
        thread::scope(|scope| {
            let handles: Vec<_> = queries
                .chunks(queries.len().div_ceil(threads))
                .map(|chunk| {
                    thread::Builder::new()
                        .stack_size(16 * 1024 * 1024)
                        .spawn_scoped(scope, move || {
                            let mut plans = String::new();
                            for (id, sql) in chunk {
                                self.render(id, sql, &mut plans);
                            }
                            plans
                        })
                        .unwrap()
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        })
    }

    fn render(&self, id: &str, sql: &str, out: &mut String) {
        let SqlStatement::Query(logical) =
            sql_to_plan(sql, self).unwrap_or_else(|e| panic!("{id} bind: {e}"))
        else {
            panic!("{id} expected a query");
        };
        writeln!(out, "== {id}\n{}", sql.trim()).unwrap();
        for workers in [1, 4, 16] {
            let config = ExecutionConfig {
                num_drivers: 8,
                hash_partitions: 32,
                execution_mode: if workers == 1 {
                    ExecutionMode::Local
                } else {
                    ExecutionMode::DistributedInProcess {
                        num_workers: workers,
                    }
                },
                ..ExecutionConfig::default()
            };
            let opt = Optimizer::for_worker_pool(
                workers,
                config.effective_broadcast_threshold_bytes(workers),
            )
            .optimize_with_stats(logical.clone(), Some(self))
            .unwrap_or_else(|e| panic!("{id} w={workers} optimize: {e}"));
            let plan = PhysicalPlanner::new_with_stats(&config, &self.sources, Some(self))
                .plan_for_workers(&opt, workers)
                .unwrap_or_else(|e| panic!("{id} w={workers} physical plan: {e}"));
            let tree = plan.display_tree();
            if workers == 1 {
                assert!(
                    !tree.contains("ShuffleExchangeExec:"),
                    "{id} local exchange\n{tree}"
                );
            }
            verify_plan_layouts(&plan, workers, &self.sources)
                .unwrap_or_else(|e| panic!("{id} w={workers} layout: {e}\n{tree}"));

            writeln!(out, "---- physical plan, workers={workers}").unwrap();
            // Derived expressions can refer to process-global column IDs. Keep the
            // operators, scan projections, pushed predicates and join residuals.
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
        }
        out.push('\n');
    }
}

fn assert_plans(name: &str, plans: String) {
    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
        omit_expression => true
    }, {
        insta::assert_snapshot!(name, plans);
    });
}

#[test]
fn tpch_sf1_physical_plans_22q() {
    let catalog = RealStatsCatalog::load(
        include_str!("../../../../tests/optimizer/real_stats/tpch_sf1_stats.json"),
        8,
    );
    let queries: Vec<_> = (1..=22)
        .map(|n| (format!("Q{n:02}"), lookup_sample_query("tpch", n).unwrap()))
        .collect();
    assert_plans(
        "physical_plans_tpch_sf1_22q",
        catalog.render_suite(&queries),
    );
}

#[test]
fn tpcds_sf1_physical_plans_99q() {
    let catalog = RealStatsCatalog::load(
        include_str!("../../../../tests/optimizer/real_stats/tpcds_sf1_stats.json"),
        24,
    );
    let queries = parse_json(include_str!(
        "../../../../tests/optimizer/real_stats/tpcds_99_queries.json"
    ))
    .unwrap();
    let queries = queries.as_ref().as_object().unwrap();
    assert_eq!(queries.len(), 99);
    let ordered: Vec<_> = (1..=99)
        .map(|n| {
            let id = format!("DS{n:02}");
            let sql = queries
                .get(&id)
                .and_then(|q| q.as_str())
                .unwrap_or_else(|| panic!("missing {id}"));
            (id, sql)
        })
        .collect();
    assert_plans(
        "physical_plans_tpcds_sf1_99q",
        catalog.render_suite(&ordered),
    );
}

/// Every `FROM` order and either side of the membership key reads `lineitem` once.
#[test]
fn grouped_membership_is_independent_of_from_order() {
    let catalog = RealStatsCatalog::load(
        include_str!("../../../../tests/optimizer/real_stats/tpch_sf1_stats.json"),
        8,
    );
    for from in [
        "customer, orders, lineitem",
        "customer, lineitem, orders",
        "orders, customer, lineitem",
        "orders, lineitem, customer",
        "lineitem, customer, orders",
        "lineitem, orders, customer",
        "customer JOIN (orders JOIN lineitem ON l_orderkey = o_orderkey) ON c_custkey = o_custkey",
        "(lineitem JOIN orders ON l_orderkey = o_orderkey) JOIN customer ON c_custkey = o_custkey",
    ] {
        for key in ["o_orderkey", "l_orderkey"] {
            let sql = format!(
                "SELECT c_name, o_orderkey, SUM(l_quantity) FROM {from} \
                 WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND {key} IN \
                 (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300) \
                 GROUP BY c_name, o_orderkey"
            );
            let SqlStatement::Query(logical) = sql_to_plan(&sql, &catalog).unwrap() else {
                panic!("expected a query");
            };
            for workers in [1, 4] {
                let tree = Optimizer::for_worker_pool(workers, 0)
                    .optimize_with_stats(logical.clone(), Some(&catalog))
                    .unwrap()
                    .display_tree();
                assert_eq!(tree.matches("lineitem").count(), 1, "{sql}\n{tree}");
            }
        }
    }
}

fn events(ids: std::ops::Range<i64>) -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("account", DataType::Int64, false),
        Field::new("event_date", DataType::Date32, false),
    ]);
    let day = goose_ir::parse_date32("2026-01-01").unwrap();
    let batch = rows_from_columns(
        &schema,
        &[
            &ids.clone().map(ScalarValue::Int64).collect::<Vec<_>>(),
            &ids.clone()
                .map(|i| ScalarValue::Int64(i % 48))
                .collect::<Vec<_>>(),
            &ids.map(|i| ScalarValue::Date32(day + (i / 32) as i32))
                .collect::<Vec<_>>(),
        ],
    );
    (schema, batch)
}

fn filtered_scan(ctx: &SessionContext) -> ExecutionProfile {
    let query = ctx
        .fixture_query("SELECT account FROM events WHERE id = 42")
        .unwrap();
    let text = query.explain().unwrap();
    assert!(
        text.contains("MorselScanExec: events projection=[account], filters=[(id = 42)]"),
        "{text}"
    );
    let stats = ctx.column_stats("events", "id").unwrap();
    assert_eq!(stats.min_value, Some(ScalarValue::Int64(0)));
    assert_eq!(stats.max_value, Some(ScalarValue::Int64(95)));
    let (batches, profile) = query.collect_with_profile().unwrap();
    assert_eq!(collect_rows(&batches), [vec![ScalarValue::Int64(42)]]);
    profile
}

#[test]
fn parquet_footer_prunes_row_groups() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("events.parquet");
    let (schema, batch) = events(0..96);
    write_parquet_file(&file, &schema, &[batch], 32).unwrap();
    let bytes = file.metadata().unwrap().len();
    let mut ctx = SessionContext::new();
    ctx.register_parquet("events", vec![file]).unwrap();
    let all = ctx.fixture_query("SELECT account FROM events").unwrap();
    let plan = all.explain().unwrap();
    assert!(
        plan.contains(&format!(
            "events: rows=exact(parquet-footer):point=96 bytes={bytes}"
        )),
        "{plan}"
    );
    let (_, full) = all.collect_with_profile().unwrap();
    let filtered = filtered_scan(&ctx);
    assert_eq!(filtered.aggregate_pruned_row_groups(), 2);
    assert!(filtered.aggregate_bytes_scanned() < full.aggregate_bytes_scanned());
}

#[test]
fn iceberg_manifest_prunes_files_and_changes_join_build() {
    let dir = TempDir::new().unwrap();
    let (schema, batch) = events(0..96);
    IcebergTableWriter::write_table(
        dir.path(),
        &schema,
        &[batch],
        Some(PartitionConfig {
            source_col: "event_date".into(),
            partition_field_name: "day".into(),
            transform: PartitionTransform::Identity,
        }),
        32,
        &[],
    )
    .unwrap();

    let mut ctx = SessionContext::new();
    let source = IcebergTableSource::open("events", dir.path(), None).unwrap();
    assert_eq!(source.try_data_files().unwrap().len(), 3);
    ctx.register_table("events", Arc::new(source));
    // The predicate is on a non-partition field, so skipping files needs id bounds.
    let filtered = filtered_scan(&ctx);
    assert_eq!(filtered.aggregate_pruned_files(), 2);

    let (schema, batch) = events(0..48);
    ctx.register_memory("accounts", schema, vec![batch]);
    let build = |predicate: &str| {
        let sql = format!(
            "SELECT e.id, a.id FROM events e JOIN accounts a ON e.account = a.id {predicate}"
        );
        let plan = ctx.fixture_query(&sql).unwrap().physical_plan().unwrap();
        let mut builds = Vec::new();
        plan.visit(&mut |node| {
            if let PhysicalPlan::HashJoin {
                build_side: BuildSide::Right,
                right,
                ..
            } = node
            {
                builds.extend(right.base_tables());
            }
        });
        builds
    };
    assert_eq!(build(""), ["accounts"]);
    assert_eq!(build("WHERE e.id = 42"), ["events"]);
}

#[test]
fn hive_prunes_nonmatching_partitions() {
    let dir = TempDir::new().unwrap();
    for day in 1..=3 {
        let part = dir.path().join(format!("ds=2026-01-{day:02}"));
        std::fs::create_dir(&part).unwrap();
        let (schema, batch) = events((day - 1) * 32..day * 32);
        write_parquet_file(&part.join("part.parquet"), &schema, &[batch], 32).unwrap();
    }
    let mut ctx = SessionContext::new();
    ctx.register_parquet_dir("events", dir.path()).unwrap();
    let (batches, profile) = ctx
        .fixture_query("SELECT id FROM events WHERE ds = DATE '2026-01-02' ORDER BY id")
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(profile.aggregate_pruned_files(), 2);
    let expected: Vec<_> = (32..64).map(|i| vec![ScalarValue::Int64(i)]).collect();
    assert_eq!(collect_rows(&batches), expected);
}
