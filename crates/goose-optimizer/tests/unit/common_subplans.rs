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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::qualified_col;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::common_subplans::CommonSubplans;
use goose_optimizer::test_utils::bindings::canonical;
#[test]
fn independently_restrict_repeated_joins_only_when_lookups_are_selective() {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([("sales", 100_000), ("items", 100), ("days", 365)]).with_ndvs([
        ("sales", "sku", 100),
        ("items", "id", 100),
        ("days", "month", 12),
        ("days", "year", 4),
    ]);
    let sales_items = inner_join(
        scan("sales", &["sku", "sold"]),
        scan("items", &["id"]),
        vec![(col("sku"), col("id"))],
    );
    let branch = |column, value| {
        let mut days = scan("days", &["date", "month", "year"]);
        let LogicalPlan::TableScan(ref mut spec) = days else {
            unreachable!()
        };
        spec.filters = vec![col(column).eq(lit(value))];
        inner_join(sales_items.clone(), days, vec![(col("sold"), col("date"))])
    };
    let union = |l: LogicalPlan, r| LogicalPlan::Union {
        schema: l.schema(),
        inputs: vec![l, r],
    };
    let output = |input| goose_optimizer::test_utils::project(input, vec![col("id")]);
    let divergent = union(
        output(branch("month", 1_i64)),
        LogicalPlan::distinct(output(branch("year", 1999))),
    );
    assert!(CommonSubplans.optimize(divergent.clone()).unwrap().1);
    assert!(
        !CommonSubplans
            .optimize_with_stats(divergent, Some(&stats))
            .unwrap()
            .1
    );
    let similar = union(branch("month", 1), branch("month", 2));
    assert!(
        CommonSubplans
            .optimize_with_stats(similar, Some(&stats))
            .unwrap()
            .1
    );
}

#[test]
fn self_join_qualifiers_cannot_share_the_wrong_side() {
    let scan = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new("id", DataType::Int64, true)]),
        ))
    };
    let (left, right) = (scan("d1"), scan("d2"));
    let schema = left.schema().merge(&right.schema());
    let p = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(qualified_col("d1", "id").eq(qualified_col("d2", "id"))),
        schema,
    };
    assert!(canonical(&p).is_some());
}

#[test]
fn shares_repeated_aggregates_over_ssa_cte_refs() {
    use goose_ir::AggFunc;
    use goose_ir::CteDef;
    use goose_ir::Expr;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_optimizer::verify::Phase;
    use goose_optimizer::verify::verify_plan;

    let def_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true).with_id(next_column_id()),
        Field::new("v", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let def_plan = LogicalPlan::TableScan(TableScanSpec::new("results", def_schema.clone()));

    let mk_branch = || {
        let ref_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true).with_id(next_column_id()),
            Field::new("v", DataType::Int64, true).with_id(next_column_id()),
        ]);
        let k = col_ref(ref_schema.field(0));
        let v = col_ref(ref_schema.field(1));
        let agg = Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![v],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let out_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true).with_id(next_column_id()),
            Field::new("s", DataType::Int64, true).with_id(next_column_id()),
        ]);
        LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: ref_schema,
            }),
            group_exprs: vec![k],
            grouping_sets: vec![],
            aggr_exprs: vec![agg],
            default_groups: vec![],
            schema: out_schema,
        }
    };

    let b1 = mk_branch();
    let b2 = mk_branch();
    let union_schema = b1.schema();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan: def_plan,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![b1, b2],
            schema: union_schema,
        }),
    };

    let (opt, changed) = CommonSubplans.optimize(plan).unwrap();
    assert!(
        changed,
        "repeated aggregates over fresh-SSA CteRefs must be shared"
    );
    verify_plan(&opt, Phase::Optimized).expect("shared CTE plan must verify cleanly");
    let LogicalPlan::WithCtes { ctes, body } = &opt else {
        panic!("expected WithCtes, got {opt}");
    };
    assert_eq!(ctes.len(), 2, "expected shared aggregate CTE to be lifted");
    let LogicalPlan::Union { inputs, .. } = body.as_ref() else {
        panic!("expected Union body, got {body}");
    };
    let mut ref_ids = Vec::new();
    for input in inputs {
        match input {
            LogicalPlan::CteRef { id, schema } => {
                assert_ne!(*id, 1, "union branch should reference the lifted agg CTE");
                ref_ids.push(schema.field(0).column_id());
            }
            other => panic!("expected direct CteRef without redundant Project, got {other}"),
        }
    }
    assert_ne!(
        ref_ids[0], ref_ids[1],
        "each CteRef site must retain distinct SSA ColumnIds"
    );
}

#[test]
fn skips_non_deterministic_scalar_functions_over_cte_refs() {
    use goose_ir::AggFunc;
    use goose_ir::CteDef;
    use goose_ir::Expr;
    use goose_ir::ScalarFunc;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;

    let t_k = next_column_id();
    let t_v = next_column_id();
    let base_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(t_k),
        Field::new("v", DataType::Int64, false).with_id(t_v),
    ]);
    let def_plan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema));

    let mk_branch = || {
        let rk = next_column_id();
        let rv = next_column_id();
        let ref_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(rk),
            Field::new("v", DataType::Int64, false).with_id(rv),
        ]);
        let volatile_arg = Expr::ScalarFunction {
            func: ScalarFunc::SamplePriority,
            args: vec![col_ref(ref_schema.field(1))],
            data_type: DataType::Int64,
        };
        let agg_expr = Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![volatile_arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let out_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(next_column_id()),
            Field::new("s", DataType::Int64, true).with_id(next_column_id()),
        ]);
        LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: ref_schema.clone(),
            }),
            group_exprs: vec![col_ref(ref_schema.field(0))],
            grouping_sets: vec![],
            aggr_exprs: vec![agg_expr],
            default_groups: vec![],
            schema: out_schema,
        }
    };

    let b1 = mk_branch();
    let b2 = mk_branch();
    let union_schema = b1.schema();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan: def_plan,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![b1, b2],
            schema: union_schema,
        }),
    };

    let (_, changed) = CommonSubplans.optimize(plan).unwrap();
    assert!(
        !changed,
        "repeated aggregates containing non-deterministic scalar functions must not be shared"
    );
}
