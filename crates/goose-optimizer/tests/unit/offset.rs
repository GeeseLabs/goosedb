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

use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::NumericBound;
use goose_ir::properties::SchemaSlotIndex;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::PredicatePushdown;
use goose_optimizer::test_utils::algebra::column_bounds;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::scan;

fn values(lo: i64, hi: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        ]),
        rows: vec![
            vec![ScalarValue::Int64(lo)],
            vec![ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(hi)],
        ],
    }
}

fn range(plan: &LogicalPlan, index: usize) -> Option<(i128, i128)> {
    column_bounds(plan, index, &HashMap::new(), None, &mut PlanMemo::new()).and_then(|bound| {
        match bound {
            NumericBound::Integer(lo, hi) => Some((lo, hi)),
            NumericBound::Decimal(..) => None,
        }
    })
}

#[test]
fn follows_only_the_requested_non_null_join_values() {
    for kind in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        let input = join(scan("l", &["k"]), values(-3, 8), kind, vec![], None);
        let mut memo = PlanMemo::new();
        assert_eq!(
            column_bounds(&input, 1, &HashMap::new(), None, &mut memo),
            Some(NumericBound::Integer(-3, 8))
        );
        // Only the requested right-side column and the join node itself are populated.
        assert_eq!(memo.certified_bound_slot_count(), 2);
    }
    let right = values(-3, 8);
    let semi = LogicalPlan::Join {
        schema: right.schema(),
        left: Box::new(scan("l", &["k"])),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::RightSemi),
        condition: None,
    };
    assert_eq!(range(&semi, 0), Some((-3, 8)));

    let mut spec = TableScanSpec::new("t", values(1, 2).schema());
    let x = col_ref(spec.schema.field(0));
    spec.filters.push(x.clone().lte(lit(1i64)));
    let scan = LogicalPlan::TableScan(spec);
    assert_eq!(range(&scan, 0), None);
    let restricted = filter(
        scan,
        x.clone().gte(lit(-3i64)).and(x.clone().lte(lit(8i64))),
    );
    let projected =
        goose_optimizer::test_utils::project_named(restricted, vec![(x + lit(1i64), "y")]);
    assert_eq!(range(&projected, 0), Some((-2, 9)));
}

#[test]
fn reordered_cte_offset_uses_the_replayed_column_before_adding_a_join_key() {
    let pair = |names: [&str; 2], values: [i64; 2]| LogicalPlan::Values {
        schema: Schema::new(
            names
                .map(|n| Field::new(n, DataType::Int64, false).with_id(goose_ir::next_column_id()))
                .to_vec(),
        ),
        rows: vec![values.map(ScalarValue::Int64).to_vec()],
    };
    for (k, n, safe) in [(0, i64::MAX, false), (i64::MAX, 10, true)] {
        let producer = pair(["k", "n"], [k, n]);
        let right = LogicalPlan::CteRef {
            id: 1,
            schema: producer.schema().project(&[1, 0]).unwrap(),
        };
        let bounds = column_bounds(
            &right,
            0,
            &HashMap::from([(1, &producer)]),
            None,
            &mut PlanMemo::new(),
        );
        assert_eq!(
            bounds,
            Some(NumericBound::Integer(i128::from(n), i128::from(n)))
        );

        let left = pair(["q", "b"], [1, 0]);
        let schema = left.schema().merge(&right.schema());
        let column = |i| col_ref(schema.field(i));
        let key = (column(0), column(3));
        let offset = (column(1), column(2) + lit(1i64));
        let predicate = offset.0.clone().eq(offset.1.clone());
        let joined = join(left, right, JoinType::Inner, vec![key.clone()], None);
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                plan: producer,
                materialized: true,
            }],
            body: Box::new(filter(joined, predicate.clone())),
        };
        let options = TraceOptions::default()
            .with_verify(true)
            .with_facts(true)
            .with_all_passes(true)
            .with_why_not("PredicatePushdown");
        let result = Optimizer::with_rules(vec![Box::new(PredicatePushdown)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(
            !result.has_verify_errors(),
            "{}",
            result.render_trace(&options)
        );
        let pass = result
            .trace
            .iter()
            .find(|p| p.rule_name == "PredicatePushdown")
            .unwrap();
        let detail = pass.why_not.as_ref().unwrap_or(&pass.root_facts);
        let trace = format!(
            "{}{} changed={} {detail}\n{}",
            result.initial_plan_tree, pass.rule_name, pass.changed, result.final_plan_tree
        );
        let out = result.plan;
        let LogicalPlan::WithCtes { body, .. } = &out else {
            panic!("{out}")
        };
        if safe {
            insta::assert_snapshot!(trace, @r"
            WithCtes
            ├─ CTE 1:
            │  └─ Values: 1 rows, schema=[k: Int64, n: Int64]
            └─ Body:
               └─ Filter: (b = (n + 1))
                  └─ Join (Inner): on=[q = k]
                     ├─ Values: 1 rows, schema=[q: Int64, b: Int64]
                     └─ CteRef 1
            PredicatePushdown changed=true rows=0 (empty), const={b=0, n=10}, not_null=[q, b, n, k], bounds={q: empty, k: empty}, equiv=[[q, k]]
            WithCtes
            ├─ CTE 1:
            │  └─ Values: 1 rows, schema=[k: Int64, n: Int64]
            └─ Body:
               └─ Join (Inner): on=[q = k], filter=(b = (n + 1))
                  ├─ Values: 1 rows, schema=[q: Int64, b: Int64]
                  └─ CteRef 1
            ");
            assert!(
                matches!(
                    &**body,
                    LogicalPlan::Join {
                        condition: Some(c),
                        ..
                    } if goose_ir::split_conjunction_ref(c)
                        == [&key.0.clone().eq(key.1.clone()), &predicate]
                ),
                "{out}"
            );
        } else {
            insta::assert_snapshot!(trace, @r"
            WithCtes
            ├─ CTE 1:
            │  └─ Values: 1 rows, schema=[k: Int64, n: Int64]
            └─ Body:
               └─ Filter: (b = (n + 1))
                  └─ Join (Inner): on=[q = k]
                     ├─ Values: 1 rows, schema=[q: Int64, b: Int64]
                     └─ CteRef 1
            PredicatePushdown changed=false 1 Filter(s) and 0 residual Join filter(s) already at lowest valid boundary
            WithCtes
            ├─ CTE 1:
            │  └─ Values: 1 rows, schema=[k: Int64, n: Int64]
            └─ Body:
               └─ Filter: (b = (n + 1))
                  └─ Join (Inner): on=[q = k]
                     ├─ Values: 1 rows, schema=[q: Int64, b: Int64]
                     └─ CteRef 1
            ");
            let LogicalPlan::Filter {
                input,
                predicate: kept,
            } = &**body
            else {
                panic!("{out}")
            };
            assert_eq!(kept, &predicate);
            assert!(
                matches!(
                    &**input,
                    LogicalPlan::Join {
                        condition: Some(c),
                        ..
                    } if *c == key.0.clone().eq(key.1.clone())
                ),
                "{out}"
            );
        }
    }
}

#[test]
fn set_and_cte_bounds_preserve_input_ownership() {
    let inputs = vec![values(1, 4), values(4, 9)];
    let schema = inputs[0].schema();
    for (join_type, expected) in [(JoinType::LeftAnti, (1, 4)), (JoinType::LeftSemi, (4, 4))] {
        let plan = LogicalPlan::Join {
            left: Box::new(inputs[0].clone()),
            right: Box::new(inputs[1].clone()),
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: Some(goose_ir::binary(
                col_ref(inputs[0].schema().field(0)),
                BinaryOp::IsNotDistinctFrom,
                col_ref(inputs[1].schema().field(0)),
            )),
            schema: schema.clone(),
        };
        assert_eq!(range(&plan, 0), Some(expected));
    }
    let union = LogicalPlan::Union {
        inputs,
        schema: schema.clone(),
    };
    let cte = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            plan: union,
            materialized: true,
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        }),
    };
    let sorted = LogicalPlan::Sort {
        input: Box::new(cte),
        exprs: vec![],
    };
    let distinct = LogicalPlan::distinct(sorted);
    assert_eq!(range(&distinct, 0), Some((1, 9)));
}

#[test]
fn replacing_a_node_in_place_resolves_new_structural_plan_id_bounds() {
    let mut a = values(1, 2);
    let b = values(3, 4);
    let mut memo = PlanMemo::new();
    let lookup = |node: &LogicalPlan, memo: &mut PlanMemo| {
        column_bounds(node, 0, &HashMap::new(), None, memo)
    };
    assert_eq!(lookup(&a, &mut memo), Some(NumericBound::Integer(1, 2)));
    assert_eq!(lookup(&b, &mut memo), Some(NumericBound::Integer(3, 4)));
    assert_eq!(memo.certified_bound_slot_count(), 2);
    // In-place replacement at the same stack address gets a distinct structural PlanId without
    // manual pointer invalidation.
    a = values(5, 6);
    assert_eq!(lookup(&a, &mut memo), Some(NumericBound::Integer(5, 6)));
    assert_eq!(lookup(&b, &mut memo), Some(NumericBound::Integer(3, 4)));
    assert_eq!(memo.certified_bound_slot_count(), 3);
}

#[test]
fn certified_bounds_propagate_decimals_through_values_filters_and_unions() {
    let d_field =
        Field::new("d", DataType::Decimal(7, 2), true).with_id(goose_ir::next_column_id());
    let dec = |c| ScalarValue::Decimal128(c, 7, 2);
    let vals = LogicalPlan::Values {
        schema: Schema::new(vec![d_field.clone()]),
        rows: vec![
            vec![dec(-500)],
            vec![ScalarValue::Null(DataType::Decimal(7, 2))],
            vec![dec(1250)],
        ],
    };
    let mut memo = PlanMemo::new();
    assert_eq!(
        column_bounds(&vals, 0, &HashMap::new(), None, &mut memo),
        Some(NumericBound::Decimal(1250, 2))
    );
    let col_d = col_ref(&d_field);
    let filtered = filter(
        vals.clone(),
        col_d
            .clone()
            .gte(Expr::Literal(dec(-200)))
            .and(col_d.lte(Expr::Literal(dec(400)))),
    );
    assert_eq!(
        column_bounds(&filtered, 0, &HashMap::new(), None, &mut memo),
        Some(NumericBound::Decimal(400, 2))
    );
    let union = LogicalPlan::Union {
        inputs: vec![filtered, vals],
        schema: Schema::new(vec![d_field]),
    };
    assert_eq!(
        column_bounds(&union, 0, &HashMap::new(), None, &mut memo),
        Some(NumericBound::Decimal(1250, 2))
    );
}

#[test]
fn wide_index_requires_the_same_unique_slot_for_every_reference() {
    let mut schema = Schema::new(
        ["l", "r"]
            .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
            .to_vec(),
    );
    let missing = |q: &str| {
        goose_ir::col_with_id(goose_ir::ColumnId(17), Some(q.into()), "x", DataType::Int64)
    };
    let left = missing("l");
    let right = missing("r");
    for extra in [None, Some("r.x")] {
        if let Some(name) = extra {
            schema.fields.push(Field::new(name, DataType::Int64, true));
        }
        let index = SchemaSlotIndex::new(&schema);
        let resolve = |e: &Expr| index.unique_slot(e);
        for c in [&left, &right, &col("x")] {
            assert_eq!(resolve(c), goose_ir::properties::column_slot(c, &schema));
        }
        assert_eq!(
            goose_optimizer::test_utils::bindings::single_slot(
                &left.clone().eq(right.clone()),
                resolve
            ),
            None
        );
    }
}

#[test]
fn wide_filter_and_many_exclusions_index_each_conjunct_once() {
    let n = 64usize;
    let fields: Vec<Field> = (0..n)
        .map(|i| {
            Field::new(format!("x{i}"), DataType::Int64, false).with_id(goose_ir::next_column_id())
        })
        .collect();
    let pred = fields
        .iter()
        .map(|f| {
            let c = col_ref(f);
            c.clone().gte(lit(0i64)).and(c.lte(lit(10i64)))
        })
        .reduce(Expr::and)
        .unwrap();
    let base = LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(fields)));
    let filtered = filter(base, pred);
    let mut memo = PlanMemo::new();
    for i in 0..n {
        assert_eq!(
            column_bounds(&filtered, i, &HashMap::new(), None, &mut memo),
            Some(NumericBound::Integer(0, 10))
        );
    }
    assert_eq!(memo.certified_bound_slot_count(), 2 * n);

    // Repeated exclusions on one slot stay O(M) with compact integer hulls.
    let single = LogicalPlan::TableScan(TableScanSpec::new(
        "u",
        Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    ));
    let sx = col_ref(single.schema().field(0));
    let mut excl_pred = sx.clone().gte(lit(0i64)).and(sx.clone().lte(lit(1000i64)));
    for k in (2..=512i64).step_by(2) {
        excl_pred = excl_pred.and(sx.clone().neq(lit(k)));
    }
    let excl_filter = filter(single, excl_pred);
    let mut excl_memo = PlanMemo::new();
    assert_eq!(
        column_bounds(&excl_filter, 0, &HashMap::new(), None, &mut excl_memo),
        Some(NumericBound::Integer(0, 1000))
    );
    assert_eq!(excl_memo.certified_bound_slot_count(), 2);
}
