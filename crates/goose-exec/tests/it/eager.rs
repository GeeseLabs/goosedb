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
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GroupingSet;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

struct MockStatsTable {
    name: &'static str,
    schema: Schema,
    rows: u64,
    bytes: u64,
    ndvs: Vec<(&'static str, u64)>,
}

impl TableSource for MockStatsTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn plan_morsels(
        &self,
        _req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        Ok((vec![], ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        _morsel: &IoMorsel,
        _morsel_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        Ok(vec![])
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::Catalog,
        })
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn distinct_estimate(&self, column: &str) -> Option<Estimate<u64>> {
        self.ndvs
            .iter()
            .find(|(c, _)| *c == column)
            .map(|(_, n)| Estimate::Point {
                value: *n,
                source: Provenance::Catalog,
            })
    }
}

fn bind(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

fn has_partial_agg_below_join(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::HashJoin { left, right, .. } => {
            contains_partial_agg(left) || contains_partial_agg(right)
        }
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Exchange { input, .. } => has_partial_agg_below_join(input),
        _ => false,
    }
}

fn contains_partial_agg(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Partial,
            ..
        } => true,
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Exchange { input, .. } => contains_partial_agg(input),
        PhysicalPlan::HashJoin { left, right, .. } => {
            contains_partial_agg(left) || contains_partial_agg(right)
        }
        _ => false,
    }
}

#[test]
fn eager_join_pushes_mergeable_aggs_and_rejects_count_distinct_across_workers() {
    let fk = bind("fk", DataType::Int64, false);
    let amount = bind("amount", DataType::Int64, false);
    let fact_schema = Schema::new(vec![fk.clone(), amount.clone()]);

    let pk = bind("pk", DataType::Int64, false);
    let label = bind("label", DataType::Utf8, false);
    let dim_schema = Schema::new(vec![pk.clone(), label.clone()]);

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "fact".into(),
            Arc::new(MockStatsTable {
                name: "fact",
                schema: fact_schema.clone(),
                rows: 1_000_000,
                bytes: 16_000_000,
                ndvs: vec![("fk", 100)],
            }) as Arc<dyn TableSource>,
        ),
        (
            "dim".into(),
            Arc::new(MockStatsTable {
                name: "dim",
                schema: dim_schema.clone(),
                rows: 100,
                bytes: 4_000,
                ndvs: vec![("pk", 100), ("label", 10)],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        schema: Schema::new(vec![fk.clone(), amount.clone(), pk.clone(), label.clone()]),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&fk), col_ref(&pk))], None),
    };

    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);

    // COUNT(DISTINCT amount) cannot eagerly push partial aggregation below the join.
    let distinct_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(join.clone()),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::count_distinct(col_ref(&amount))],
        schema: Schema::new(vec![label.clone(), bind("cd", DataType::Int64, false)]),
    };
    let distinct_plan = planner.plan_for_workers(&distinct_agg, 4).unwrap();
    assert!(
        !has_partial_agg_below_join(&distinct_plan),
        "COUNT(DISTINCT) must not push Partial HashAgg below join:\n{}",
        distinct_plan.display_tree()
    );

    // Ordered-set quantiles have no mergeable partial state.
    for (func, args) in [
        (AggFunc::Median, vec![col_ref(&amount)]),
        (
            AggFunc::PercentileCont,
            vec![col_ref(&amount), goose_ir::lit(0.5f64)],
        ),
    ] {
        let agg = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(join.clone()),
            group_exprs: vec![col_ref(&label)],
            grouping_sets: vec![],
            aggr_exprs: vec![Expr::Aggregate {
                func,
                args,
                order_by: vec![],
                filter: None,
                distinct: false,
                data_type: DataType::Float64,
                ignore_nulls: false,
                limit: None,
            }],
            schema: Schema::new(vec![label.clone(), bind("q", DataType::Float64, true)]),
        };
        let planned = planner.plan_for_workers(&agg, 4).unwrap();
        assert!(
            !contains_partial_agg(&planned),
            "{func}: {}",
            planned.display_tree()
        );
    }

    // Mergeable SUM / AVG over a high-reduction fact table push Partial HashAgg below the join.
    for (agg_expr, out_ty) in [
        (goose_ir::sum(col_ref(&amount)), DataType::Int64),
        (goose_ir::avg(col_ref(&amount)), DataType::Float64),
    ] {
        let agg = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(join.clone()),
            group_exprs: vec![col_ref(&label)],
            grouping_sets: vec![],
            aggr_exprs: vec![agg_expr],
            schema: Schema::new(vec![label.clone(), bind("v", out_ty, true)]),
        };
        let planned = planner.plan_for_workers(&agg, 4).unwrap();
        assert!(
            has_partial_agg_below_join(&planned),
            "expected Partial HashAgg below join:\n{}",
            planned.display_tree()
        );
    }
}

#[test]
fn eager_rollup_skips_pre_expand_partial_when_input_is_already_distinct() {
    let k = bind("k", DataType::Int64, true);
    let base_schema = Schema::new(vec![k.clone()]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "base".into(),
        Arc::new(MockStatsTable {
            name: "base",
            schema: base_schema.clone(),
            rows: 100_000,
            bytes: 800_000,
            ndvs: vec![("k", 500)],
        }) as Arc<dyn TableSource>,
    )]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("base", base_schema.clone()));
    let distinct = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(scan.clone()),
        group_exprs: vec![col_ref(&k)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: base_schema,
    };

    let rollup_over = |input: LogicalPlan| LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(input),
        group_exprs: vec![col_ref(&k)],
        grouping_sets: vec![
            GroupingSet {
                id: 0,
                keys: vec![0],
            },
            GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![goose_ir::count(lit(1i64))],
        schema: Schema::new(vec![
            k.clone(),
            bind("__grouping_id", DataType::Int64, false),
            bind("cnt", DataType::Int64, false),
        ]),
    };

    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);

    let raw_plan = planner.plan(&rollup_over(scan)).unwrap();
    let distinct_plan = planner.plan(&rollup_over(distinct)).unwrap();

    fn has_partial_below_expand(plan: &PhysicalPlan) -> bool {
        match plan {
            PhysicalPlan::Expand { input, .. } => contains_partial_agg(input),
            PhysicalPlan::HashAgg { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Exchange { input, .. } => has_partial_below_expand(input),
            _ => false,
        }
    }

    assert!(
        has_partial_below_expand(&raw_plan),
        "expected eager Partial HashAgg below Expand for raw scan:\n{}",
        raw_plan.display_tree()
    );
    assert!(
        !has_partial_below_expand(&distinct_plan),
        "must not insert redundant Partial HashAgg below Expand over already-distinct input:\n{}",
        distinct_plan.display_tree()
    );
}

#[test]
fn eager_join_savings_depend_on_fact_ndv_and_total_arguments() {
    let fk = bind("fk", DataType::Int64, false);
    let x = bind("x", DataType::Decimal(12, 2), true);
    let text = bind("text", DataType::Utf8, true);
    let fact_schema = Schema::new(vec![fk.clone(), x.clone(), text.clone()]);

    let pk = bind("pk", DataType::Int64, false);
    let label = bind("label", DataType::Utf8, true);
    let dim_schema = Schema::new(vec![pk.clone(), label.clone()]);

    let make_catalog = |fk_ndv: u64| -> HashMap<String, Arc<dyn TableSource>> {
        HashMap::from([
            (
                "fact".into(),
                Arc::new(MockStatsTable {
                    name: "fact",
                    schema: fact_schema.clone(),
                    rows: 100_000,
                    bytes: 3_200_000,
                    ndvs: vec![("fk", fk_ndv)],
                }) as Arc<dyn TableSource>,
            ),
            (
                "dim".into(),
                Arc::new(MockStatsTable {
                    name: "dim",
                    schema: dim_schema.clone(),
                    rows: 10_000,
                    bytes: 400_000,
                    ndvs: vec![("pk", 10_000), ("label", 100)],
                }) as Arc<dyn TableSource>,
            ),
        ])
    };

    let join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        schema: Schema::new(vec![
            fk.clone(),
            x.clone(),
            text.clone(),
            pk.clone(),
            label.clone(),
        ]),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&fk), col_ref(&pk))], None),
    };

    let agg_with = |arg: Expr, out_ty: DataType| LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(join.clone()),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(arg)],
        schema: Schema::new(vec![label.clone(), bind("s", out_ty, true)]),
    };

    let config = ExecutionConfig::default();

    // High reduction (100K rows -> 100 distinct fk) with total expression pushes down.
    let reduced_catalog = make_catalog(100);
    let reduced_planner = PhysicalPlanner::new(&config, &reduced_catalog);

    let div_by_two = Expr::BinaryExpr {
        left: Box::new(col_ref(&x)),
        op: BinaryOp::Div,
        right: Box::new(lit(2i64)),
        data_type: DataType::Float64,
    };
    assert!(has_partial_agg_below_join(
        &reduced_planner
            .plan(&agg_with(div_by_two.clone(), DataType::Float64))
            .unwrap()
    ));

    let coalesced = Expr::ScalarFunction {
        func: ScalarFunc::Coalesce,
        args: vec![col_ref(&x), lit(ScalarValue::Decimal128(0, 12, 2))],
        data_type: DataType::Decimal(12, 2),
    };
    assert!(has_partial_agg_below_join(
        &reduced_planner
            .plan(&agg_with(coalesced, DataType::Decimal(38, 2)))
            .unwrap()
    ));

    // Fallible expressions (division by zero, division by nullable column, fallible cast) must NOT
    // push down.
    let div_by_zero = Expr::BinaryExpr {
        left: Box::new(col_ref(&x)),
        op: BinaryOp::Div,
        right: Box::new(lit(0i64)),
        data_type: DataType::Float64,
    };
    assert!(!has_partial_agg_below_join(
        &reduced_planner
            .plan(&agg_with(div_by_zero, DataType::Float64))
            .unwrap()
    ));

    let div_by_col = Expr::BinaryExpr {
        left: Box::new(col_ref(&x)),
        op: BinaryOp::Div,
        right: Box::new(col_ref(&x)),
        data_type: DataType::Float64,
    };
    assert!(!has_partial_agg_below_join(
        &reduced_planner
            .plan(&agg_with(div_by_col, DataType::Float64))
            .unwrap()
    ));

    let fallible_cast = goose_ir::cast(col_ref(&text), DataType::Int64);
    assert!(!has_partial_agg_below_join(
        &reduced_planner
            .plan(&agg_with(fallible_cast, DataType::Int64))
            .unwrap()
    ));

    // Unique fact key (100K rows, 100K distinct fk) declines eager pushdown even for total args.
    let unique_catalog = make_catalog(100_000);
    let unique_planner = PhysicalPlanner::new(&config, &unique_catalog);
    assert!(!has_partial_agg_below_join(
        &unique_planner
            .plan(&agg_with(div_by_two, DataType::Float64))
            .unwrap()
    ));
}
