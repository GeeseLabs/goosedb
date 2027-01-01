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

//! Planned benchmark queries satisfy the physical plan invariants, and each
//! class of hand-built violation reports the operator that breaks it.

use std::any::Any;
use std::sync::Arc;
use std::thread;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::planner::PhysicalCteDef;
use goose_exec::planner::VerifyError;
use goose_exec::planner::VerifyErrorKind;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_sample::lookup_sample_query;
use goose_session::SessionContext;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

/// Planning-only table described by recorded SF1 statistics.
struct StatsTable {
    name: String,
    schema: Schema,
    rows: u64,
    bytes: u64,
    columns: Vec<(String, ColumnStatistics)>,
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
        let mut columns = Vec::new();
        for column in table
            .get_field("columns")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
        {
            let column_name = column.get_field("name").unwrap().as_str().unwrap();
            let ty = data_type(column.get_field("type").unwrap().as_str().unwrap());
            let VariantRef::Boolean(nullable) = column.get_field("nullable").unwrap() else {
                panic!("invalid nullability for {name}.{column_name}");
            };
            let bound = |key| match column.get_field(key).unwrap() {
                VariantRef::String(s) => ScalarValue::Utf8(s.into()).cast_to(&ty).ok(),
                _ => None,
            };
            columns.push((
                column_name.to_owned(),
                ColumnStatistics {
                    min_value: bound("min"),
                    max_value: bound("max"),
                    null_count: Some(count(column, "null_count")),
                    nan_count: (!ty.is_float()).then_some(0),
                    distinct_count: Some(Estimate::Exact {
                        value: count(column, "distinct_count"),
                        source: Provenance::ParquetFooter,
                    }),
                },
            ));
            fields.push(Field::new(column_name, ty, nullable));
        }
        Self {
            name: name.to_owned(),
            schema: Schema::new(fields),
            rows: count(table, "num_rows"),
            bytes: count(table, "file_bytes"),
            columns,
        }
    }

    fn stats(&self, column: &str) -> Option<&ColumnStatistics> {
        self.columns
            .iter()
            .find_map(|(name, stats)| (name == column).then_some(stats))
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
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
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
        self.stats(column).cloned()
    }
    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        let stats = self.stats(column)?;
        Some((
            stats.min_value.as_ref()?.as_integer()?,
            stats.max_value.as_ref()?.as_integer()?,
        ))
    }
    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        Ok((Vec::new(), ScanPlanStats::default()))
    }
    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        Ok(Vec::new())
    }
}

fn catalog(json: &str) -> Vec<(String, Arc<dyn TableSource>)> {
    let fixture = parse_json(json).unwrap();
    let tables = fixture
        .as_ref()
        .get_field("tables")
        .unwrap()
        .as_object()
        .unwrap();
    tables
        .iter()
        .map(|(name, table)| {
            let source: Arc<dyn TableSource> = Arc::new(StatsTable::new(name, table));
            (name.to_owned(), source)
        })
        .collect()
}

/// Plan each query for one and four workers and report every violation together.
fn verify_suite(tables: &[(String, Arc<dyn TableSource>)], queries: &[(String, &str)]) {
    let violation = |id: &str, sql: &str, workers: usize| -> Option<String> {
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
        let mut ctx = SessionContext::with_config(config);
        for (name, source) in tables {
            ctx.register_table(name.clone(), source.clone());
        }
        // Debug planners verify before returning, so a violation arrives as an error.
        let plan = match ctx
            .query_logical_plan(sql)
            .and_then(|logical| ctx.physical_query_plan(&logical))
        {
            Ok(plan) => plan,
            Err(e) => return Some(format!("{id} w={workers}: {e:?}")),
        };
        [plan.verify_for_workers(workers), plan.verify()]
            .into_iter()
            .find_map(Result::err)
            .map(|e| format!("{id} w={workers}: {e}\n{}", plan.display_tree()))
    };
    // Deeply nested subqueries need more than the test harness stack.
    let threads = GlobalContext::current().available_parallelism().min(4);
    let failures: Vec<String> = thread::scope(|scope| {
        let handles: Vec<_> = queries
            .chunks(queries.len().div_ceil(threads))
            .map(|chunk| {
                thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        let mut failures = Vec::new();
                        for (id, sql) in chunk {
                            for workers in [1, 4] {
                                failures.extend(violation(id, sql, workers));
                            }
                        }
                        failures
                    })
                    .unwrap()
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn tpch_plans_verify() {
    let tables = catalog(include_str!(
        "../../../tests/optimizer/real_stats/tpch_sf1_stats.json"
    ));
    let queries: Vec<_> = (1..=22)
        .map(|n| (format!("Q{n:02}"), lookup_sample_query("tpch", n).unwrap()))
        .collect();
    verify_suite(&tables, &queries);
}

#[test]
fn tpcds_plans_verify() {
    let tables = catalog(include_str!(
        "../../../tests/optimizer/real_stats/tpcds_sf1_stats.json"
    ));
    let queries = parse_json(include_str!(
        "../../../tests/optimizer/real_stats/tpcds_99_queries.json"
    ))
    .unwrap();
    let queries = queries.as_ref().as_object().unwrap();
    let ordered: Vec<_> = (1..=99)
        .map(|n| {
            let id = format!("DS{n:02}");
            let sql = queries.get(&id).and_then(|q| q.as_str()).unwrap();
            (id, sql)
        })
        .collect();
    verify_suite(&tables, &ordered);
}

fn int(name: &str) -> Field {
    Field::new(name, DataType::Int64, false).with_id(goose_ir::next_column_id())
}

fn scan(table: &str, columns: &[&str]) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(table, Schema::new(columns.iter().map(|c| int(c)).collect())),
    }
}

fn final_agg(input: PhysicalPlan) -> PhysicalPlan {
    let k_field = input.schema().field(0).clone();
    PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(input),
        group_exprs: vec![goose_ir::col_ref(&k_field)],
        aggr_exprs: vec![],
        mode: HashAggMode::Final,
        schema: Schema::new(vec![k_field]),
    }
}

fn cte_ref(id: u64) -> PhysicalPlan {
    PhysicalPlan::CteRef {
        id,
        schema: Schema::new(vec![int("k")]),
        partitioning: None,
    }
}

fn error(path: &str, kind: VerifyErrorKind) -> Result<(), VerifyError> {
    Err(VerifyError {
        path: path.to_owned(),
        kind,
    })
}

#[test]
fn column_outside_the_input_names_its_operator() {
    let plan = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(scan("t", &["k"])),
            exprs: vec![col("missing")],
            schema: Schema::new(vec![int("missing")]),
        }),
        predicate: Expr::Literal(ScalarValue::Boolean(true)),
    };
    assert_eq!(
        plan.verify(),
        error(
            "Filter/0:Project",
            VerifyErrorKind::UnresolvedColumn {
                context: "Project",
                column: "missing".into(),
            }
        )
    );
}

#[test]
fn union_inputs_must_match_the_declared_width() {
    let plan = PhysicalPlan::Union {
        inputs: vec![scan("t", &["k"]), scan("u", &["k", "v"])],
        schema: Schema::new(vec![int("k")]),
    };
    assert_eq!(
        plan.verify(),
        error(
            "Union",
            VerifyErrorKind::WidthMismatch {
                context: "Set input column",
                expected: 1,
                actual: 2,
            }
        )
    );
}

#[test]
fn distributed_final_aggregate_needs_partitioned_input() {
    let unpartitioned = final_agg(scan("t", &["k"]));
    // Without an exchange the plan reads as local, where any input is complete.
    assert_eq!(unpartitioned.verify(), Ok(()));
    let Err(err) = unpartitioned.verify_for_workers(4) else {
        panic!("a sharded scan cannot feed a final aggregate");
    };
    assert_eq!(err.path, "HashAgg");
    assert!(
        matches!(
            err.kind,
            VerifyErrorKind::MissingExchange {
                operator: "Final aggregate",
                ..
            }
        ),
        "{err}"
    );
    let base = scan("t", &["k"]);
    let k_col = goose_ir::col_ref(base.schema().field(0));
    let partitioned = final_agg(PhysicalPlan::Exchange {
        input: Box::new(base),
        partitioning: Partitioning::Hash(vec![k_col], 4),
    });
    assert_eq!(partitioned.verify(), Ok(()));
    assert_eq!(partitioned.verify_for_workers(4), Ok(()));
}

#[test]
fn cte_references_need_an_acyclic_enclosing_definition() {
    let with = |ctes: Vec<(u64, PhysicalPlan)>, body| PhysicalPlan::WithCtes {
        ctes: ctes
            .into_iter()
            .map(|(id, plan)| PhysicalCteDef { id, plan })
            .collect(),
        body: Box::new(body),
    };
    let dangling = with(vec![(1, scan("t", &["k"]))], cte_ref(2));
    assert_eq!(
        dangling.verify(),
        error(
            "WithCtes/1:CteRef",
            VerifyErrorKind::DanglingCteRef { id: 2 }
        )
    );
    let cyclic = with(vec![(1, cte_ref(2)), (2, cte_ref(1))], cte_ref(1));
    assert!(
        matches!(
            cyclic.verify(),
            Err(VerifyError {
                kind: VerifyErrorKind::CteCycle { .. },
                ..
            })
        ),
        "{:?}",
        cyclic.verify()
    );
    // A definition may read an outer definition with its own name.
    let shadowing = with(
        vec![(1, scan("t", &["k"]))],
        with(vec![(1, cte_ref(1))], cte_ref(1)),
    );
    assert_eq!(shadowing.verify(), Ok(()));
}

#[test]
fn verify_v2_checks_cte_contract_ordering_broadcast_and_strict_column_id() {
    use goose_exec::planner::BuildSide;
    use goose_ir::JoinType;
    use goose_ir::SortExpr;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;

    // 1. CteRef declaring Hash(k, 4) when enclosing PhysicalCteDef delivers Any ->
    //    CteContractMismatch.
    let bad_cte_scan = scan("t", &["k"]);
    let bad_cte_schema = bad_cte_scan.schema();
    let bad_cte = PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: 1,
            plan: bad_cte_scan,
        }],
        body: Box::new(PhysicalPlan::CteRef {
            id: 1,
            schema: bad_cte_schema.clone(),
            partitioning: Some(Partitioning::Hash(
                vec![col_ref(bad_cte_schema.field(0))],
                4,
            )),
        }),
    };
    assert!(
        matches!(
            bad_cte.verify_for_workers(4),
            Err(VerifyError {
                kind: VerifyErrorKind::CteContractMismatch { id: 1, .. },
                ..
            })
        ),
        "{:?}",
        bad_cte.verify_for_workers(4)
    );

    // Matching CteRef contract passes.
    let good_cte_scan = scan("t", &["k"]);
    let good_cte_schema = good_cte_scan.schema();
    let good_ref_schema = Schema::new(vec![int("k")]);
    let good_cte = PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: 1,
            plan: PhysicalPlan::Exchange {
                input: Box::new(good_cte_scan),
                partitioning: Partitioning::Hash(vec![col_ref(good_cte_schema.field(0))], 4),
            },
        }],
        body: Box::new(PhysicalPlan::CteRef {
            id: 1,
            schema: good_ref_schema.clone(),
            partitioning: Some(Partitioning::Hash(
                vec![col_ref(good_ref_schema.field(0))],
                4,
            )),
        }),
    };
    assert_eq!(good_cte.verify_for_workers(4), Ok(()));

    // 2. Ordering closure check on root.
    let unordered = scan("t", &["k"]);
    let req_order = vec![SortExpr::new(
        col_ref(unordered.schema().field(0)),
        true,
        false,
    )];
    assert!(matches!(
        unordered.verify_for_workers_with_order(1, &req_order),
        Err(VerifyError {
            kind: VerifyErrorKind::OrderingUnsatisfied { .. },
            ..
        })
    ));
    let sorted = PhysicalPlan::Sort {
        input: Box::new(unordered),
        exprs: req_order.clone(),
    };
    assert_eq!(sorted.verify_for_workers_with_order(1, &req_order), Ok(()));

    // 3. Broadcast on illegal join side (Right join with Broadcast right) -> ReplicatedInput.
    let l = scan("l", &["k"]);
    let r = PhysicalPlan::Exchange {
        input: Box::new(scan("r", &["k"])),
        partitioning: Partitioning::Broadcast,
    };
    let lk = col_ref(l.schema().field(0));
    let rk = col_ref(r.schema().field(0));
    let bad_bcast_join = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        schema: l.schema().merge(&r.schema()),
        left: Box::new(l),
        right: Box::new(r),
        join_type: JoinType::Right,
        on: vec![(lk, rk)],
        null_equals_null: vec![],
        filter: None,
        output_projection: None,
    };
    assert!(
        matches!(
            bad_bcast_join.verify_for_workers(4),
            Err(VerifyError {
                kind: VerifyErrorKind::ReplicatedInput { .. },
                ..
            })
        ),
        "{:?}",
        bad_bcast_join.verify_for_workers(4)
    );

    // 4. Strict ColumnId binding rejects a wrong bound ColumnId even when bare name matches.
    let id_in = next_column_id();
    let id_wrong = next_column_id();
    let bound_schema = Schema::new(vec![Field::new("k", DataType::Int64, false).with_id(id_in)]);
    let wrong_col = col_ref(&Field::new("k", DataType::Int64, false).with_id(id_wrong));
    let bad_id_filter = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", bound_schema),
        }),
        predicate: Expr::BinaryExpr {
            left: Box::new(wrong_col),
            op: goose_ir::BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
            data_type: DataType::Boolean,
        },
    };
    assert!(
        matches!(
            bad_id_filter.verify(),
            Err(VerifyError {
                kind: VerifyErrorKind::UnresolvedColumn { .. },
                ..
            })
        ),
        "{:?}",
        bad_id_filter.verify()
    );
}
