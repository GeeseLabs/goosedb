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
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::redundant_elim::*;

#[test]
fn scan_rebinding_preserves_layout_and_predicates() {
    let raw = goose_optimizer::test_utils::scan("t", &["unused", "k", "v"])
        .schema()
        .with_global_ids();
    let predicate = col_ref(raw.field(2)).gt(goose_ir::lit(0_i64));
    let mut scan = goose_ir::TableScanSpec::new("t", raw);
    scan.projection = Some(vec![1, 2]);
    scan.filters.push(predicate.clone());
    let input = goose_optimizer::test_utils::filter(LogicalPlan::TableScan(scan), predicate);
    let source = input.schema();
    let output = source.with_global_ids();
    let project = |schema| LogicalPlan::Project {
        input: Box::new(input.clone()),
        exprs: source.fields.iter().map(col_ref).collect(),
        schema,
    };
    let (plan, changed) = RedundantElimination
        .optimize(project(output.clone()))
        .unwrap();
    assert!(changed);
    assert_eq!(plan.schema(), output);
    let LogicalPlan::Filter { input, predicate } = &plan else {
        panic!("expected filter")
    };
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        panic!("expected scan")
    };
    assert_eq!(
        *predicate,
        col_ref(output.field(1)).gt(goose_ir::lit(0_i64))
    );
    assert_eq!(scan.filters, std::slice::from_ref(predicate));

    // Rebasing an alias qualifier onto a scan preserves the qualifier and rebinds predicates.
    let mut qualified_output = output.clone();
    qualified_output.fields[0].qualifier = Some("other".into());
    let (qualified_plan, qualified_changed) = RedundantElimination
        .optimize(project(qualified_output.clone()))
        .unwrap();
    assert!(qualified_changed);
    assert_eq!(qualified_plan.schema(), qualified_output);
    assert_eq!(
        qualified_plan.schema().field(0).qualifier.as_deref(),
        Some("other")
    );
    assert!(matches!(qualified_plan, LogicalPlan::Filter { .. }));

    for change in [
        |s: &mut Schema| s.fields.swap(0, 1),
        |s: &mut Schema| s.fields[0].name = "renamed".into(),
        |s: &mut Schema| s.fields[0].nullable = false,
        |s: &mut Schema| s.fields[0].data_type = DataType::Int32,
    ] {
        let mut schema = output.clone();
        change(&mut schema);
        let plan = project(schema);
        assert_eq!(
            RedundantElimination.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }
}

#[test]
fn qualifier_clearing_project_ignores_literal_dotted_column_and_protects_qualified_match() {
    let dotted_raw = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_qualifier("q"),
        Field::new("q.x", DataType::Int64, true),
    ])
    .with_global_ids();
    let dotted_input =
        LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", dotted_raw.clone()));
    let mut dotted_cleared = dotted_raw.clone();
    dotted_cleared.fields[0].qualifier = None;
    let dotted_plan = LogicalPlan::Project {
        input: Box::new(dotted_input.clone()),
        exprs: dotted_raw.fields.iter().map(col_ref).collect(),
        schema: dotted_cleared,
    };
    assert_eq!(
        RedundantElimination.optimize(dotted_plan).unwrap(),
        (dotted_input, true)
    );

    let qualified_raw = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_qualifier("q"),
        Field::new("x", DataType::Int64, true).with_qualifier("q"),
    ])
    .with_global_ids();
    let qualified_input =
        LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", qualified_raw.clone()));
    let mut qualified_cleared = qualified_raw.clone();
    qualified_cleared.fields[0].qualifier = None;
    let qualified_plan = LogicalPlan::Project {
        input: Box::new(qualified_input.clone()),
        exprs: qualified_raw.fields.iter().map(col_ref).collect(),
        schema: qualified_cleared,
    };
    assert_eq!(
        RedundantElimination.optimize(qualified_plan).unwrap(),
        (qualified_input, true)
    );
}

#[test]
fn mixed_bound_and_unbound_schema_is_not_rebased() {
    let mut raw = Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Int64, true).with_id(goose_ir::ColumnId(1)),
    ]);
    let mut scan = goose_ir::TableScanSpec::new("t", raw.clone());
    let pred = Expr::Column {
        id: goose_ir::ColumnId(2),
        qualifier: None,
        name: "x".into(),
        data_type: DataType::Int64,
    }
    .gt(goose_ir::lit(0_i64));
    scan.filters.push(pred.clone());
    let input = goose_optimizer::test_utils::filter(LogicalPlan::TableScan(scan), pred);
    raw.fields[1].id = goose_ir::ColumnId(2);
    let plan = LogicalPlan::Project {
        input: Box::new(input.clone()),
        exprs: input.schema().fields.iter().map(col_ref).collect(),
        schema: raw,
    };
    assert_eq!(
        RedundantElimination.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn non_volatile_empty_and_contradictory_union_branches_prune_while_volatile_stays() {
    let survivor = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("t", &["k"]),
        vec![(goose_ir::cast(goose_ir::col("k"), DataType::Int8), "n")],
    );
    let schema = survivor.schema();
    for count in [0, 1, 256] {
        let mut inputs = vec![empty(schema.clone()); count];
        inputs.push(survivor.clone());
        let union = LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        let (out, changed) = RedundantElimination.optimize(union).unwrap();
        assert!(changed);
        assert_eq!(out, survivor);
    }

    // A contradictory non-volatile branch prunes alongside a survivor and preserves output schema.
    let base = goose_optimizer::test_utils::scan("u", &["k"]);
    let base_schema = base.schema();
    let k = col_ref(base_schema.field(0));
    let contradictory = goose_optimizer::test_utils::filter(
        base.clone(),
        k.clone()
            .lt(goose_ir::lit(1_i64))
            .and(k.clone().gt(goose_ir::lit(2_i64))),
    );
    let out_schema = base_schema.with_global_ids().with_qualifier("u_out");
    let (pruned, changed) = RedundantElimination
        .optimize(LogicalPlan::Union {
            inputs: vec![contradictory, base.clone()],
            schema: out_schema.clone(),
        })
        .unwrap();
    assert!(changed);
    assert_eq!(pruned.schema(), out_schema);
    assert!(!matches!(pruned, LogicalPlan::Union { .. }));

    // A volatile contradictory branch must remain in place.
    let volatile_dead = goose_optimizer::test_utils::filter(
        base.clone(),
        goose_ir::scalar_fn(goose_ir::ScalarFunc::Random, vec![])
            .gt(goose_ir::lit(0.5_f64))
            .and(k.clone().lt(goose_ir::lit(1_i64)))
            .and(k.gt(goose_ir::lit(2_i64))),
    );
    let volatile_union = LogicalPlan::Union {
        inputs: vec![volatile_dead, base],
        schema: base_schema,
    };
    assert_eq!(
        RedundantElimination
            .optimize(volatile_union.clone())
            .unwrap(),
        (volatile_union, false)
    );
}

#[test]
fn a_distinct_union_can_flatten_children_that_a_bag_union_must_retain() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]).with_global_ids();
    let leaf = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![goose_ir::ScalarValue::Int32(1)]],
    };
    let union = |inputs, distinct| {
        let u = LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        if distinct {
            LogicalPlan::distinct(u)
        } else {
            u
        }
    };
    for (outer_distinct, inner_distinct, n) in [
        (true, true, 3),
        (true, false, 3),
        (false, false, 3),
        (false, true, 2),
    ] {
        let nested = union(
            vec![
                union(vec![leaf.clone(), leaf.clone()], inner_distinct),
                leaf.clone(),
            ],
            outer_distinct,
        );
        let (out, changed) = RedundantElimination.optimize(nested).unwrap();
        let union_node = if outer_distinct {
            let LogicalPlan::Aggregate { input, .. } = &out else {
                panic!("expected distinct aggregate over union: {out:?}")
            };
            input.as_ref()
        } else {
            &out
        };
        let LogicalPlan::Union { inputs, .. } = union_node else {
            panic!("expected union")
        };
        assert_eq!((inputs.len(), changed), (n, n == 3));
    }
}

#[test]
fn merges_safe_adjacent_projects_and_guards_fallible_or_duplicated_exprs() {
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_ir::col_with_id;
    use goose_ir::lit;
    use goose_ir::next_column_id;

    let a_id = next_column_id();
    let b_id = next_column_id();
    let scan_schema = Schema::new(vec![
        Field::new("a", DataType::Float64, true).with_id(a_id),
        Field::new("b", DataType::Float64, true).with_id(b_id),
    ]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", scan_schema));

    // 1. Safe single-use arithmetic + column rename fuses into a single Project.
    let inner_x = next_column_id();
    let inner_b = next_column_id();
    let inner = LogicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![
            goose_ir::binary(
                col_with_id(a_id, None, "a", DataType::Float64),
                BinaryOp::Add,
                lit(1.0f64),
            ),
            col_with_id(b_id, None, "b", DataType::Float64),
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Float64, true).with_id(inner_x),
            Field::new("b", DataType::Float64, true).with_id(inner_b),
        ]),
    };
    let outer_y = next_column_id();
    let outer = LogicalPlan::Project {
        input: Box::new(inner),
        exprs: vec![goose_ir::binary(
            col_with_id(inner_x, None, "x", DataType::Float64),
            BinaryOp::Mul,
            lit(2.0f64),
        )],
        schema: Schema::new(vec![
            Field::new("y", DataType::Float64, true).with_id(outer_y),
        ]),
    };
    let (fused, changed) = RedundantElimination.optimize(outer).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &fused else {
        panic!("expected fused Project");
    };
    assert!(matches!(input.as_ref(), LogicalPlan::TableScan(_)));

    // 2. Fallible inner expression (integer division) must NOT fuse/drop.
    let i_id = next_column_id();
    let int_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "ti",
        Schema::new(vec![Field::new("i", DataType::Int64, true).with_id(i_id)]),
    ));
    let div_id = next_column_id();
    let fallible_inner = LogicalPlan::Project {
        input: Box::new(int_scan),
        exprs: vec![goose_ir::binary(
            lit(10i64),
            BinaryOp::Div,
            col_with_id(i_id, None, "i", DataType::Int64),
        )],
        schema: Schema::new(vec![Field::new("q", DataType::Int64, true).with_id(div_id)]),
    };
    let fallible_outer = LogicalPlan::Project {
        input: Box::new(fallible_inner),
        exprs: vec![lit(1i64)],
        schema: Schema::new(vec![
            Field::new("c", DataType::Int64, false).with_id(next_column_id()),
        ]),
    };
    let (kept, changed) = RedundantElimination.optimize(fallible_outer).unwrap();
    assert!(!changed);
    let LogicalPlan::Project { input, .. } = &kept else {
        panic!("expected Project");
    };
    assert!(matches!(input.as_ref(), LogicalPlan::Project { .. }));
}

#[test]
fn empty_unary_chain_keeps_output_fields_and_one_row_sources() {
    let src = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
    let mut node = LogicalPlan::Filter {
        input: Box::new(empty(src.clone())),
        predicate: goose_ir::lit(true),
    };
    node = LogicalPlan::Project {
        input: Box::new(node),
        exprs: vec![goose_ir::col("x")],
        schema: src.clone(),
    };
    node = LogicalPlan::Sort {
        input: Box::new(node),
        exprs: vec![],
    };
    node = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(node),
            exprs: vec![],
        }),
        skip: 0,
        fetch: Some(1),
    };
    node = LogicalPlan::Limit {
        input: Box::new(node),
        skip: 1,
        fetch: None,
    };
    node = LogicalPlan::distinct(node);
    node = LogicalPlan::Window {
        input: Box::new(node),
        window_exprs: vec![],
        partition_limit: None,
        schema: src,
    };
    node = LogicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        input: Box::new(node),
        outer_on: None,
        exprs: vec![],
        fields: vec![Field::new("item", DataType::Int32, true)],
    };
    let expected = empty(node.schema());
    assert_eq!(RedundantElimination.optimize(node).unwrap().0, expected);
    let one = LogicalPlan::one_row();
    assert!(!is_empty(&one));
}

#[test]
fn empty_joins_preserve_errors_and_preserved_rows() {
    use goose_ir::JoinType::*;
    let scan = goose_optimizer::test_utils::scan("t", &["x"]);
    let zero = empty(Schema::empty());
    let run = |join_type: JoinType, left: LogicalPlan, right: LogicalPlan| {
        let schema = Schema::new(join_type.output_columns(
            left.schema().fields,
            right.schema().fields,
            |f| f.nullable = true,
        ));
        RedundantElimination
            .optimize(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                condition: None,
                kind: goose_ir::JoinKind::Regular(join_type),
                schema,
            })
            .unwrap()
            .0
    };
    for jt in [Inner, Cross, LeftSemi, RightSemi, Left, Right, LeftAnti] {
        assert_eq!(is_empty(&run(jt, zero.clone(), scan.clone())), jt != Right);
        assert_eq!(
            is_empty(&run(jt, scan.clone(), zero.clone())),
            !matches!(jt, Left | LeftAnti)
        );
    }
    assert_eq!(run(LeftAnti, scan.clone(), zero.clone()), scan);
    let failing = LogicalPlan::Project {
        schema: scan.schema(),
        input: Box::new(scan),
        exprs: vec![goose_ir::lit(1i64) / goose_ir::lit(0i64)],
    };
    assert!(!is_empty(&run(Inner, zero, failing)));
}

#[test]
fn union_alignment_preserves_output_qualifier() {
    let branch = Schema::new(vec![
        Field::new("x", DataType::Int64, true)
            .with_qualifier("b")
            .with_id(goose_ir::next_column_id()),
    ]);
    let schema = branch.with_qualifier("u").with_global_ids();
    let union = LogicalPlan::Union {
        inputs: vec![
            empty(schema.clone()),
            LogicalPlan::TableScan(goose_ir::TableScanSpec::new("b", branch)),
        ],
        schema,
    };
    let (plan, _) = RedundantElimination.optimize(union).unwrap();
    assert!(matches!(plan, LogicalPlan::Project { .. }));
    assert_eq!(plan.schema().field(0).qualifier.as_deref(), Some("u"));
}

#[test]
fn union_alignment_and_alias_fusion_keep_visible_ids() {
    let scan = goose_optimizer::test_utils::scan("t", &["x"]);
    let schema = scan.schema().with_global_ids();
    let union = |inputs, distinct| {
        let u = LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        if distinct {
            LogicalPlan::distinct(u)
        } else {
            u
        }
    };
    let zero = empty(schema.clone());
    let optimize = |p| RedundantElimination.optimize(p).unwrap().0;
    assert_eq!(
        optimize(union(vec![zero.clone(), zero.clone()], false)),
        zero
    );
    let single = optimize(union(vec![zero.clone(), scan.clone()], false));
    assert_eq!(single.schema(), schema);
    assert!(matches!(single, LogicalPlan::Project { .. }));
    let distinct = optimize(union(vec![zero, scan], true));
    assert!(distinct.is_distinct_aggregate());
    let output = schema.with_global_ids().with_qualifier("out");
    let result = optimize(LogicalPlan::Project {
        exprs: vec![col_ref(single.schema().field(0))],
        input: Box::new(single),
        schema: output.clone(),
    });
    assert_eq!(result.schema(), output);
    assert_eq!(result.schema().field(0).qualifier.as_deref(), Some("out"));
    assert!(matches!(&result, LogicalPlan::TableScan(_)));
}
