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
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::CommonSubplans;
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
    assert!(CommonSubplans::new().optimize(divergent.clone()).unwrap().1);
    assert!(
        !CommonSubplans::new()
            .optimize_with_stats(divergent, Some(&stats))
            .unwrap()
            .1
    );
    let similar = union(branch("month", 1), branch("month", 2));
    assert!(
        CommonSubplans::new()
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
            Schema::new(vec![
                Field::new("id", DataType::Int64, true).with_id(goose_ir::next_column_id()),
            ]),
        ))
    };
    let (left, right) = (scan("d1"), scan("d2"));
    let schema = left.schema().merge(&right.schema());
    let p = LogicalPlan::Join {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            goose_ir::col_ref(left.schema().field(0))
                .eq(goose_ir::col_ref(right.schema().field(0))),
        ),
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

    let (opt, changed) = CommonSubplans::new().optimize(plan).unwrap();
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

    let (_, changed) = CommonSubplans::new().optimize(plan).unwrap();
    assert!(
        !changed,
        "repeated aggregates containing non-deterministic scalar functions must not be shared"
    );
}

#[test]
fn shares_commuted_inner_equijoin_with_pruned_projection_and_keeps_outer_join_ordered() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_optimizer::verify::Phase;
    use goose_optimizer::verify::verify_plan;

    let make_scan = |table: &str, cols: &[&str], projection: Option<Vec<usize>>| {
        let schema = Schema::new(
            cols.iter()
                .map(|name| Field::new(*name, DataType::Int64, true).with_id(next_column_id()))
                .collect(),
        );
        let mut spec = TableScanSpec::new(table, schema);
        spec.projection = projection;
        LogicalPlan::TableScan(spec)
    };

    // Branch 1: cte_items(id, val) INNER JOIN cte_prices(id, amount) -> [val, amount]
    let i1 = make_scan("cte_items", &["id", "val"], None);
    let p1 = make_scan("cte_prices", &["id", "amount"], None);
    let j1_schema = i1.schema().merge(&p1.schema());
    let j1_cond = col_ref(i1.schema().field(0)).eq(col_ref(p1.schema().field(0)));
    let j1 = LogicalPlan::Join {
        left: Box::new(i1),
        right: Box::new(p1),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(j1_cond),
        schema: j1_schema.clone(),
    };
    let b1 = LogicalPlan::Project {
        exprs: vec![col_ref(j1_schema.field(1)), col_ref(j1_schema.field(3))],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, true).with_id(next_column_id()),
            Field::new("b", DataType::Int64, true).with_id(next_column_id()),
        ]),
        input: Box::new(j1),
    };

    // Branch 2: commuted cte_prices(id, amount) INNER JOIN cte_items(id) -> [amount, id]
    let p2 = make_scan("cte_prices", &["id", "amount"], None);
    let i2 = make_scan("cte_items", &["id", "val"], Some(vec![0]));
    let j2_schema = p2.schema().merge(&i2.schema());
    let j2_cond = col_ref(p2.schema().field(0)).eq(col_ref(i2.schema().field(0)));
    let j2 = LogicalPlan::Join {
        left: Box::new(p2),
        right: Box::new(i2),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(j2_cond),
        schema: j2_schema.clone(),
    };
    let b2 = LogicalPlan::Project {
        exprs: vec![col_ref(j2_schema.field(1)), col_ref(j2_schema.field(2))],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, true).with_id(next_column_id()),
            Field::new("b", DataType::Int64, true).with_id(next_column_id()),
        ]),
        input: Box::new(j2),
    };

    let union = LogicalPlan::Union {
        schema: b1.schema(),
        inputs: vec![b1, b2],
    };
    let (opt, changed) = CommonSubplans::new().optimize(union).unwrap();
    assert!(
        changed,
        "commuted inner equijoins with different pruned projections must share one CTE:\n{opt}"
    );
    verify_plan(&opt, Phase::Optimized).expect("shared commuted inner join must verify cleanly");
    assert!(
        matches!(opt, LogicalPlan::WithCtes { .. }),
        "expected WithCtes wrapper, got:\n{opt}"
    );

    // Negative guard: LEFT JOIN is not commutative and must never match its swapped form.
    let li1 = make_scan("cte_items", &["id", "val"], None);
    let lp1 = make_scan("cte_prices", &["id", "amount"], None);
    let lj1_schema = li1.schema().merge(&lp1.schema());
    let lj1 = LogicalPlan::Join {
        condition: Some(col_ref(li1.schema().field(0)).eq(col_ref(lp1.schema().field(0)))),
        left: Box::new(li1),
        right: Box::new(lp1),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        schema: lj1_schema.clone(),
    };
    let lb1 = LogicalPlan::Project {
        exprs: vec![col_ref(lj1_schema.field(3))],
        schema: Schema::new(vec![
            Field::new("amount", DataType::Int64, true).with_id(next_column_id()),
        ]),
        input: Box::new(lj1),
    };
    let lp2 = make_scan("cte_prices", &["id", "amount"], None);
    let li2 = make_scan("cte_items", &["id", "val"], None);
    let lj2_schema = lp2.schema().merge(&li2.schema());
    let lj2 = LogicalPlan::Join {
        condition: Some(col_ref(lp2.schema().field(0)).eq(col_ref(li2.schema().field(0)))),
        left: Box::new(lp2),
        right: Box::new(li2),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        schema: lj2_schema.clone(),
    };
    let lb2 = LogicalPlan::Project {
        exprs: vec![col_ref(lj2_schema.field(1))],
        schema: Schema::new(vec![
            Field::new("amount", DataType::Int64, true).with_id(next_column_id()),
        ]),
        input: Box::new(lj2),
    };
    let outer_union = LogicalPlan::Union {
        schema: lb1.schema(),
        inputs: vec![lb1, lb2],
    };
    let (_, outer_changed) = CommonSubplans::new().optimize(outer_union).unwrap();
    assert!(
        !outer_changed,
        "LEFT JOIN must never be treated as commutative by CommonSubplans"
    );
}

#[test]
fn computed_scan_filters_survive_repeated_inlining_rounds() {
    use goose_ir::Expr;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_optimizer::Optimizer;
    use goose_optimizer::TraceOptions;
    use goose_optimizer::rules::InlineCte;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::scan;

    let int = |name: &str| goose_ir::col_typed(None, name, DataType::Int64);
    let x = || cast(int("x"), DataType::Float64);
    let simple = col("x").gt(lit(0i64));
    let case = Expr::Case {
        operand: None,
        when_then: vec![(simple.clone(), lit(true))],
        else_expr: Some(Box::new(lit(false))),
        data_type: DataType::Boolean,
    };
    for (predicate, share, snapshot) in [
        (simple, false, None),
        (x().gt(lit(1.0)), true, Some("computed_scan")),
        (case, true, None),
        (((x() * lit(2.0)) + x()).gt(lit(1.0)), true, None),
        (
            (int("x") % int("y")).gt(lit(0i64)),
            false,
            Some("fallible_scan"),
        ),
    ] {
        let branch = |p| filter(scan("t", &["x", "y"]), p);
        let left = branch(predicate.clone());
        let right = branch(col("y").gt(lit(2i64)).and(predicate));
        let plan = LogicalPlan::Union {
            schema: left.schema(),
            inputs: vec![left, right],
        };
        if let Some(name) = snapshot {
            let options = TraceOptions::default()
                .with_facts(true)
                .with_verify(true)
                .with_all_passes(true)
                .with_why_not("CommonSubplans");
            let result = Optimizer::with_rules(vec![Box::new(CommonSubplans::new())], 1)
                .optimize_with_trace_options(plan.clone(), None, &options)
                .unwrap();
            assert!(
                !result.has_verify_errors(),
                "{:?}",
                result.first_verify_error()
            );
            insta::with_settings!({snapshot_path => "../snapshots"}, {
                insta::assert_snapshot!(name, result.render_trace(&options));
            });
        }
        goose_optimizer::test_utils::assert_converges_bound(&plan);
        let (out, changed) = CommonSubplans::new().optimize(plan).unwrap();
        assert_eq!(changed, share, "{}", out.display_tree());
        assert_eq!(
            InlineCte.optimize(out.clone()).unwrap(),
            (out.clone(), false)
        );
        assert_eq!(
            CommonSubplans::new().optimize(out.clone()).unwrap(),
            (out, false)
        );
    }
}
